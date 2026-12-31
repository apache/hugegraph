# Server runtime and query contracts

This guide covers Server configuration, wire formats, query semantics and transaction
ownership. Use it when upgrading applications or changing the
Server runtime. Deployment instructions remain in the [build guide](BUILDING.md)
and [Server module guidance](../hugegraph-server/AGENTS.md).

## Runtime and client configuration

The runtime uses TinkerPop 3.8.1 and Groovy 4.0.25. Build and run every module with Java
17. Applications migrating from TinkerPop 3.5.1 must review the full version interval,
including the configuration changes below.

### Upgrading Gremlin scripts

Server queries, jobs, schema templates and Store scan filters now use
[Groovy script policies](security/groovy-script-policies.md) by default.
Test scripts and serializers before upgrading. Use the REST management APIs for
account and role administration. The Server startup flag `-s` does not select
the script mode.

### Server example data

Runnable Server examples load `hugegraph-example.properties` from their classpath. Each JVM
uses a dedicated graph name and a new `hugegraph-example-*` directory under the Java
temporary directory, with separate `data` and `wal` subdirectories. Reloading without
a reset reuses that JVM's example data. The default reset clears only the example graph.
Each new JVM run leaves its own directory for inspection. For repeated runs, set
`-Djava.io.tmpdir` to a dedicated scratch directory. Inspect or remove the
`hugegraph-example-*` directories after the JVMs using them have exited.

### Preloading example data

`bin/start-hugegraph.sh -p true` regenerates `conf/gremlin-server-preload.yaml` and
`scripts/example-preload.groovy` on each start. The source templates can be
read-only, but both directories must be writable so the launcher can replace
generated files on subsequent starts.
If copying or editing either file fails, the launcher exits with a nonzero status
before starting the server, even if files from an earlier run exist.

### Required JVM module options

Server, store initialization, store dumping and Gremlin Console always load the
distribution's `bin/jvm-module.options`. Keep this file with the shipped scripts;
each launcher rejects a missing or unreadable file. Required module permissions
are independent of caller options, so custom `JAVA_OPTIONS` or the Server launcher's
`-j` option do not replace them. Gremlin Console retains its existing
`JAVA_OPTIONS` defaults; store dumping retains its existing command-line interface.
The shared file opens `java.nio` for HBase's reflective `java.nio.Bits.unaligned()`
check during `HBasePlatformDependent` initialization, including on x86 Java 17.
It also opens `java.lang` for SOFA RPC's `ProviderInvoker` initialization, which
reflects on `Throwable.cause`.

PD and Store use their own `bin/jvm-module.options` for the module permission needed
by Hessian serialization on Java 17. Their tests and cluster launchers use the same
component files. CI checks positive-test and startup logs for Java module-access
errors and unsupported JVM options, including errors printed without failing the
operation.

### Gremlin WebSocket authentication

With the standard HugeGraph channelizer and `StandardAuthenticator`, the first
Gremlin WebSocket request checks the signed-in account and its permissions.
For the standard local and PD-backed managers behind the auth proxy, the
connection reuses a successful check while the local role-cache version
stays the same. Elapsed time alone never triggers a recheck. Scripts,
Bytecode and session requests follow the same rules.

The following changes advance the local role-cache version.

- With local auth, the writing Server clears its caches on auth changes.
  Each Raft peer also clears the graph's auth caches when it commits
  replicated auth records or restores a snapshot. Ordinary graph writes
  and server heartbeats leave the version unchanged.
- With PD-backed auth, the writing Server clears cached users and roles
  after changes such as project deletion, even if publishing the event
  fails. Other Servers clear their caches on notification or watch restart.

Each connection rechecks its own account and permissions on its next
request after the version changes. For example, if Alice loses
read access, her next request fails and her connection closes. Bob's next
request also triggers a check after the shared cache clear. If his account
version and permissions are unchanged, he keeps his session.

There is no fixed time limit on reuse. On a Server that misses a PD
notification, a connection may keep its permissions until the cache is cleared,
the watch restarts or the client reconnects. Expiring an individual cache
entry does not advance the version. A remote provider (`auth.remote_url`)
does not report its version to the local proxy. For this provider and
other managers without a local version, every request rechecks the grant.

Every request checks the connection identity. Token logins also call the
configured token validator on every request. Password logins fail if the
account changes during credential validation.

Checks run in request order on each connection. For non-admin users,
`AuthManager.currentRole` checks the account version and reads the role in
one call. With `auth.remote_url`, upgrade all remote authentication providers
to support this method before upgrading the servers that call them. Token
validation can require a separate call.
Users with access only to a business graph need no grant on the auth graph.

The server uses a dedicated pool of up to `gremlinPool` workers for these
checks. `maxWorkQueueSize` (minimum one) limits both the pending requests
per connection, including the active check, and the checks waiting for a
worker across connections. Only the first pending request on each connection
competes for a worker.

The effective server `evaluationTimeout` (milliseconds) also bounds the
time from arrival in this queue through the authentication check. A queued
request keeps its original deadline. Query execution has its own timeout
after dispatch. Policy mode applies its normal time limit to nonpositive
or oversized settings. In legacy mode a nonpositive setting disables the
authentication deadline.

- `TOO_MANY_REQUESTS` means a queue was full. The rejected request was not
  dispatched. Back off before retrying it on the same connection. A retry
  follows the same version and token checks.
- `SERVER_ERROR_TIMEOUT` means the authentication deadline elapsed. The server
  closes the connection and ignores late results. An in-flight provider
  call can continue until its own timeout.
- `UNAUTHORIZED` means the account, token or permissions no longer match.
  `SERVER_ERROR` means the server could not complete the check. Both
  outcomes prevent dispatch and close the connection and its sessions.

An account or permission update alone does not close idle connections or
cancel work already dispatched. In policy mode, session cleanup can interrupt
work still running. After a disconnect, reconnect with valid credentials
and start a new session. Check outstanding transactions before retrying
writes. HTTP requests continue to use per-request authentication. Custom
authentication handlers must implement their own revalidation.

### Gremlin and HStore transport reconnection

In legacy mode, the Gremlin security manager permits reads of the gRPC shaded Netty property
`io.grpc.netty.shaded.io.grpc.netty.useCustomAllocator` and the DNS cache setting
`networkaddress.cache.ttl`. gRPC reads these settings when it builds a DNS resolver or
rebuilds a transport, including after a PD or Store restart during a Gremlin request.
Gremlin cannot set or clear these system properties. It also cannot change the separate
JDK security property `networkaddress.cache.ttl` through `java.security.Security.setProperty`.
Trusted code outside Gremlin can still configure these settings. Sensitive system
properties such as `user.home` remain unreadable from Gremlin. The allocator flag is read
on every allocator invocation. Its whitelist entry permits direct script reads of this
exact property, but does not permit other gRPC properties or bulk property enumeration.

HStore constructs each target's lazy channel and stub pools on the calling thread so
initialization retains the caller's Gremlin security context. The client publishes
the pool after all channels are constructed. If construction throws a runtime exception
or an error, it closes the partial pool and reports the failure; a subsequent request can retry.
Cleanup failures are retained as suppressed exceptions, and an original error is rethrown
unchanged. RPC transport work remains asynchronous. This change does not grant Gremlin permission to create
threads or thread groups.

The shared gRPC framework and provider discovery initialize during normal PD/framework
bootstrap before Server accepts Gremlin requests. This does not initialize the pools
for every future Store target. Unit checks that obtain a stub verify lazy pool
construction; a successful RPC and its readback are separate runtime checks.

### Launcher GC options

Use `bin/start-hugegraph.sh -g g1` (or `-g G1`) to select G1 explicitly.
`-g zgc` and `-g ZGC` select ZGC; other values are rejected. Without `-g`, the
launcher preserves the JVM's collector choice or the collector set by the caller in
`JAVA_OPTIONS`. When `JAVA_OPTIONS` is empty, `-j "JVM_OPTIONS"` supplies the caller
options instead.

For the default or G1 path, the launcher supplies `-XX:+ParallelRefProcEnabled`,
`-XX:InitiatingHeapOccupancyPercent=50` and `-XX:G1RSetUpdatingPauseTimePercent=5`
before the caller's options, so caller values override these tuning defaults. For
example, `bin/start-hugegraph.sh -g g1 -j "-XX:InitiatingHeapOccupancyPercent=45"`
uses G1 with an occupancy threshold of 45 when `JAVA_OPTIONS` is empty.

Do not combine explicit `-g` selection with a different collector in `JAVA_OPTIONS`
or `-j`; the JVM rejects conflicting collector selections.

### Launcher memory budget

The default launcher heap uses half the smaller of host available memory and the
remaining budget under visible cgroup v1/v2 hard limits, with a 512 MiB minimum and a
32 GiB maximum. It refuses startup when the effective budget is below 512 MiB.
If a known hard limit has missing, unreadable or invalid usage, the budget is zero;
the launcher refuses startup instead of using host memory. For cgroup v1, numeric
unlimited values are recognized only when `uname -m` reports `x86_64`, `aarch64` or
`riscv64` and `getconf PAGESIZE` returns a positive integer. The threshold is the
signed 64-bit maximum rounded down to that page size. Recognized unlimited levels
are skipped so readable finite ancestors still apply; without a finite limit,
host sizing remains available. Unknown or masked machine names, or an unavailable
or invalid page size, keep numeric limits on the finite-limit path.

Inactive file cache can contribute to this budget on a warm restart. For a finite
cgroup v2 limit, the launcher checks the immediate cgroup children of that reclaim
target. If any child's `memory.min` is nonzero, missing, invalid or unreadable, it
excludes cache credit at that limit: child cache may be protected from ancestor reclaim.
If the target directory cannot be enumerated, or a child cannot be searched, cache
credit is also excluded because child protection cannot be determined. Ordinary
searchable directories without cgroup controller files are skipped.
Unprotected children retain the existing warm-cache budget, including inherited and
nested hard limits. A cgroup's own `memory.min` does not block cache credit for its
own limit; another ancestor can still constrain it through child protection.
The cgroup v1 cache calculation is unchanged.

This is a startup estimate, not a guarantee against runtime OOM. Native allocations
and concurrent processes also consume memory. Explicit heap options retain their
existing precedence; see [container heap sizing](../docker/README.md#server-heap-sizing).

### Arthas diagnostics

Server and Store bundle Arthas 4.1.5, managed by the root POM. PD does not embed
an Arthas agent. Diagnostic ports bind to `127.0.0.1` by default. Administrators
can explicitly configure another valid address, including wildcard `0.0.0.0` or
`::`; `localhost` is normalized to `127.0.0.1`. Wildcard listeners can accept both
IPv4 and IPv6 depending on the OS/JVM configuration; restrict both in firewall
rules. Server's `PUT /arthas`
requires authentication to be enabled and the caller to be an authenticated administrator.
Without authentication, the Server endpoint returns HTTP 403, including requests
from localhost or through a reverse proxy. Store has no equivalent administrator
authentication, so `GET /v1/arthasstart` always returns HTTP 403.

For local diagnosis of either running service, use its distribution's bundled
helper as the same OS user that owns the JVM:

```bash
bin/arthas.sh
```

The distribution prepares the agent in `lib/arthas` at build time. The helper
requires JDK 17 and uses `bin/pid`, without downloads, runtime extraction, a user
cache, service restarts or configuration edits. A new local agent listens on
`127.0.0.1:3658`, with HTTP, MCP and reverse tunnels disabled. Use `--pid` or
`--telnet-port` for another running instance, and `--command version` for a one-time
command. Interactive mode requires a terminal; for pipes, scripts or `docker exec`
without `-it`, use `--command` instead. Run `bin/arthas.sh --help` for usage.
When the helper exits, including after `--command`, `quit`, or INT/TERM/HUP, it
stops the agent and all its diagnostic sessions; the application JVM keeps running.
SIGKILL or a host failure cannot run this cleanup: stop any surviving agent manually.
For remote diagnosis, log in to the service host over SSH and run the same command,
or explicitly configure a reachable listener with appropriate authentication and
network access controls as described below.
Official Server (including HStore) and Store images include JDK 17, so the same
helper works inside the container, for example
`docker exec -it <store-container> /hugegraph-store/bin/arthas.sh`.
A JRE-only installation needs JDK 17 for this helper.
If the Server API has already activated Arthas, connect to its existing telnet
port instead: `bin/arthas.sh --telnet-port 8562` with the default configuration.
Use `--target-ip` to select another bind address, for example
`bin/arthas.sh --target-ip 0.0.0.0` or
`bin/arthas.sh --target-ip ::1 --telnet-port 8562 --command version`.
The default is `127.0.0.1`; `localhost` maps to `127.0.0.1`. Wildcard addresses
`0.0.0.0` and `::` may accept both IPv4 and IPv6; the helper connects and cleans
up through `127.0.0.1` for either wildcard. Remote clients connect
to the service host's actual reachable address, not the wildcard address.
An already running agent retains its listener and authentication settings;
helper options do not reconfigure it. To switch to the helper's
HTTP-disabled defaults, run `bin/arthas.sh --telnet-port 8562 --command stop`, then
`bin/arthas.sh`; this stops only Arthas, and leaves the service JVM running.
Arthas can execute code inside the JVM. OS attach permissions control initial
activation; HugeGraph administrator authentication protects only the activation
API, not subsequent diagnostic connections. We recommend enabling Arthas native
authentication, especially when binding beyond loopback. However, native defaults
allow connections from `127.0.0.1` to skip authentication even with credentials;
other OS users or containers in the same Pod can still connect this way. To disable
this bypass, set `-Darthas.localConnectionNonAuth=false` on the service JVM and
restart it. Restrict host/Pod and port-forward access to trusted operators, and
limit firewall rules, port mappings and SSH forwarding accordingly. Authentication
does not encrypt telnet
or ordinary HTTP traffic; use a protected network or encrypted transport for
remote access. Avoid concurrent helper sessions because exiting one stops the
shared agent. A disabled-command list is optional and is not access control.

Pass native Arthas credentials when starting or reusing an agent:

```bash
bin/arthas.sh --target-ip 0.0.0.0 \
    --username diagnostics --password '<arthas-password>'
```

Use single-line credentials; printable ASCII avoids the bundled Arthas 4.1.5
telnet client's Unicode limitation. Password-only use defaults to username `arthas`.
Native JVM credentials also apply to helper-started agents: if the target JVM has
`-Darthas.username` or `-Darthas.password`, supply the effective credentials with
`--username` / `--password` for authenticated commands and cleanup, especially
when `-Darthas.localConnectionNonAuth=false` is set. The helper does not clear
native credentials when the corresponding option is omitted.
These credentials are separate from HugeGraph accounts. Batch commands and exit
cleanup use the supplied credentials automatically. For interactive diagnosis,
if prompted, enter `auth --username diagnostics <arthas-password>` in the Arthas
console. Existing agents require their existing credentials; passing new values
does not change them. Password arguments may appear in shell history and process
listings, so handle them on a trusted host. With `--username` alone, native Arthas
generates a password only when none is already configured in the target JVM's
native settings; otherwise it uses that inherited password. Supply `--password` for
authenticated batch commands and automatic cleanup. If cleanup fails, the helper
returns nonzero and the agent may remain running; use the configured or generated credentials with
native `auth`, then `stop`, to close it without stopping the service JVM.

[Arthas native authentication](https://arthas.aliyun.com/en/doc/auth.html) remains
optional and follows upstream defaults: `arthas.localConnectionNonAuth=true`
allows connections from `127.0.0.1` to skip authentication. The helper uses a private
configuration, so editing `lib/arthas/arthas.properties` does not configure it.
If required, the target JVM property `-Darthas.localConnectionNonAuth=false` is
honored after restarting the service JVM. Arthas 4.1.5 generates a password when
binding `0.0.0.0` or `::` without an effective native password and prints it in the target
JVM output and Arthas log; explicitly supplying credentials is more convenient
for remote diagnosis and authenticated cleanup.

Authenticated Server administrators can continue using `PUT /arthas` without an
additional enable switch or restart. Its HTTP/telnet interfaces use the configured
bind address; HugeGraph disables the optional MCP endpoint. The activation response
still contains the same four Arthas configuration keys. For API activation with
native credentials, add `-Darthas.username=diagnostics` and
`-Darthas.password=<arthas-password>` to the Server JVM startup options and restart
Server before activation. These are native JVM properties, not new REST
configuration keys, and also apply to agents started by the local helper as described
above. They may expose secrets in process listings. Without native
credential settings, a specific non-loopback bind address does not require login; wildcard
binds use the generated password described above. API activation alone
leaves the agent running until an operator sends `stop`; connecting through the
helper applies the helper's exit cleanup to that existing agent too.

Before reusing an API-started agent, leave `session` and `stop` out of
`arthas.disabled_commands` (or its legacy alias). `session` verifies the target
PID; `stop` closes Arthas without stopping the service JVM. Existing configurations
remain accepted, but failed PID verification or listener cleanup makes the helper
print an error and exit nonzero; the agent may remain running. To recover from an
agent with `stop` disabled, remove that restriction and restart the service before
activating Arthas again. Newly attached local agents keep both commands available.

No commands are disabled by default. Administrators can optionally set
`arthas.disabled_commands=jad,mc` to restrict selected commands for API activation;
new local agents do not inherit this list.

The existing `arthas.ip`, `arthas.httpPort`, `arthas.telnetPort` and
`arthas.disabledCommands` options configure the Server API-activated agent.
The distribution uses `arthas.telnet_port`, `arthas.http_port` and
`arthas.disabled_commands`. These snake_case keys take precedence over the legacy
camelCase aliases when both are present, including explicit default values.
Conflicting values produce a warning naming both keys and the effective key when
the agent is activated. Remove the unused alias to avoid ambiguity. Store's legacy
configuration fields are retained; the local helper does not read them.

For a synchronous one-time command, POST `{"action":"exec","command":"version"}`
to the agent's `/api` endpoint without a `sessionId`. Check `state=SUCCEEDED`, the
`body.results` version and command status, and `body.jobStatus=TERMINATED`; HTTP 200
alone also occurs for failed commands. Arthas 4.1.5 includes the upstream
[terminal-process interrupt fix](https://github.com/alibaba/arthas/pull/3079) and
[foreground-job cleanup fix](https://github.com/alibaba/arthas/pull/3094), so cleanup
can remove a session whose foreground command has already terminated.
It also includes the [MCP-disabled HTTP handler fix](https://github.com/alibaba/arthas/pull/3127).

Clients that explicitly call `init_session` must call `close_session` when finished.
After closing, `session_info` for that ID reports `state=FAILED` with `session not found`.
[`ArthasApiTest`](../hugegraph-server/hugegraph-test/src/main/java/org/apache/hugegraph/api/ArthasApiTest.java)
covers one-time execution, explicit session execution and removal.

### Serializer configuration

Use the Gremlin configuration files shipped with the upgraded Server. Serializer classes
move from `org.apache.tinkerpop.gremlin.driver.ser` to
`org.apache.tinkerpop.gremlin.util.ser`. The supplied remote configurations include the
corresponding HugeGraph registries.

The Java Driver sample `gremlin-driver-settings.yaml` and Gremlin Console's
`remote.yaml` now default to GraphBinary V1. The serializer entry changes as follows:

```diff
- className: org.apache.tinkerpop.gremlin.driver.ser.GraphSONMessageSerializerV1d0
+ className: org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1
```

Keep the HugeGraph builder and registry in both client configurations:

```yaml
serializer:
  className: org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1
  config:
    serializeResultToString: false
    builder: org.apache.hugegraph.io.HugeGraphTypeSerializerRegistryBuilder
    ioRegistries: [org.apache.hugegraph.io.HugeGraphIoRegistry]
```

GraphBinary preserves graph elements and UUID IDs for Java Driver accessors such as
`Result.getVertex()` and `Result.get(UUID.class)`. Untyped GraphSON V1 decodes these
results as maps and strings.

`remote-objects.yaml` serves the Cypher HTTP JSON path and continues to use
`org.apache.tinkerpop.gremlin.util.ser.GraphSONUntypedMessageSerializerV1` with
`HugeGraphIoRegistry`. It retains its duplicate registry entry as a TinkerPop driver
compatibility workaround.

For the server, keep the GraphBinary builder and registry. The serializer order is
GraphBinary, untyped GraphSON V1/V2/V3, then typed GraphSON V2/V3. The GraphSON entries
keep the HugeGraph registry. The first entries look like this:

```yaml
serializers:
  - className: org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1
    config:
      serializeResultToString: false
      builder: org.apache.hugegraph.io.HugeGraphTypeSerializerRegistryBuilder
      ioRegistries: [org.apache.hugegraph.io.HugeGraphIoRegistry]
  - className: org.apache.tinkerpop.gremlin.util.ser.GraphSONUntypedMessageSerializerV1
    config:
      serializeResultToString: false
      ioRegistries: [org.apache.hugegraph.io.HugeGraphIoRegistry,
                     org.apache.hugegraph.io.HugeGraphSONV1MessageIoRegistry]
```

The full ordering is in `gremlin-server.yaml`. `application/json` selects untyped V1 in
the supplied server configuration variants.

Typed GraphSON is available for the supported simple values and IDs, not as a
replacement for untyped serialization of every HugeGraph schema or graph object. Typed
V1 is not registered: its legacy `@class` deserialization can construct Java objects
before request authentication. V2/V3 use `@type`/`@value`.

GraphBinary uses `HugeGraphTypeSerializerRegistryBuilder` to write HugeGraph IDs as
their underlying values. Schema results use standard maps and Blob values use standard
binary values (`ByteBuffer` in the Java Driver), including when nested in returned
vertices, edges or collections. `Optional` results carry their value or `null` when
empty, including results from `graph.variables().get()`. `File` results retain the map
shape `{"file": "name"}` using the file name, including inside nested results. Untyped
GraphSON V1 keeps the legacy Tree array of `key`/`value` entries and accepts scalar as
well as element keys through the additional `HugeGraphSONV1MessageIoRegistry` in that
serializer's configuration. Keep this registry limited to untyped V1 messages. Standard
graph-file IO and typed GraphSON serializers keep `HugeGraphIoRegistry` alone and use
the TinkerPop Tree format for their negotiated version.

HugeGraph enums such as `DataType.TEXT` and `Directions.OUT` return their names over
GraphBinary, including in maps and lists. `graph.schema()` returns a map with
`propertykeys`, `vertexlabels`, `edgelabels` and `indexlabels` lists, using the same
schema conversion. TinkerPop enums retain their native wire types. Backend `Shard`
values, including `graph.metadata(HugeType.VERTEX, 'splits', size)`, return standard
maps with `start`, `end` and an exact 64-bit `length`, including inside lists and maps.
The default Driver does not need a private Shard serializer.

Local edge ID filters accept both serialized strings and native edge IDs in mixed
collections: `hasId(not(without(ids)))` and `hasId(within(ids))` agree on membership and
count. Numeric and string vertex IDs keep their distinct types.

Groovy interpolated strings (`GString`, including subclasses) return as standard strings
over GraphBinary, including inside lists and maps. For example, `def value = 42;
"value:${value}"` returns `"value:42"`. The untyped GraphSON path retains the
legacy GString bean map with its `values` and `strings` fields.

Cypher extension predicates use the TinkerPop predicate constructor through the
translator extension point. Computed-expression regex filters retain whole-string
matching (`String.matches`), so `"marko"` matches `"mar.*"` and does not match `"ark"`.
The public `cypherRegex`, `cypherIsString`, `cypherIsNode` and `cypherIsRelationship`
factories imported by the bundled Gremlin configuration use that same adapter, so the
Gremlin translation returned by `EXPLAIN` can be replayed.

Cypher results normalize HugeGraph IDs, including values nested in collections, maps and
paths. Cyclic results and nesting deeper than 32 levels are rejected.

The default script engine is Gremlin Groovy. Validate application scripts against the
full TinkerPop 3.5.1 to 3.8.1 upgrade interval before deploying.

## HStore backend metrics

The `GET /metrics/backend` response reports the active HStore node count for
each HStore graph in the integer `nodes` field. When PD returns an empty store
list, `nodes` is `0` and there is no `exception` field. If the PD lookup fails,
`nodes` remains `0` for compatibility and `exception` reports the PD error code
or gRPC status. Use both response fields to distinguish an empty cluster from a
failed metrics lookup.

## YAML configuration safety

Jackson JSON and YAML modules share the root BOM version. Fabric8 kubeconfig extensions
can contain integer and decimal values; the K8s configuration regression verifies auto-
configuration without contacting a cluster.

The TinkerPop 3.8.1 runtime uses SnakeYAML 2.2, Spring Boot 2.5.15 and Spring Framework
5.3.27. The Boot patch keeps PD and Store's YAML startup loader compatible with
SnakeYAML 2.x. These versions belong to the upgraded runtime; do not apply the SnakeYAML
override to a TinkerPop 3.5.1 deployment. The runtime also manages Jackson YAML 2.15.2
so Fabric8 can read kubeconfig with SnakeYAML 2.2. Store's Log4j SLF4J binding and CLI
logging use 2.18.0; Store Node retains its Boot-managed Log4j core version.

Quota templates and PD-delivered Store configuration accept standard YAML maps, lists
and scalars. Custom Java object tags such as `!!com.example.Type` are rejected before
object construction. Keep these files as configuration data; Java class names used as
ordinary string values remain supported.

## List property compatibility

The public TinkerPop `Graph.Features` contract changes:
`features().vertex().properties().supportsUniformListValues()` and
`features().edge().properties().supportsUniformListValues()` now return `false` instead
of `true`. Clients and compatibility tests that inspect these flags may stop enabling
uniform-list operations. The corresponding graph-variable flag remains `true`.

HugeGraph still supports vertex and edge properties whose schema declares `LIST`
cardinality with `valueList()` and a supported element type, for example
`schema.propertyKey("tags").asText().valueList().create()`. Values must match the
schema's element type. This schema capability does not provide arbitrary Java `List`
values for `SINGLE` properties. The feature-reporting change itself does not remove
stored lists or require rewriting existing list data.

When upgrading, review client feature-detection branches. Applications using HugeGraph
list properties should retain their explicit element type and `LIST` schema, and verify
list writes and reads with that schema. Generic TinkerPop clients should honor the
reported feature flags; do not treat a skipped uniform-list compatibility test as
validation of HugeGraph's schema list path.

## Query semantics

### Algorithm job permissions

With authentication enabled, submitting an algorithm job requires read access
on the target graph and both `WRITE` and `EXECUTE` on its `TASK` resource.
The Server checks the target graph space and graph before allocating a task
ID. A `GREMLIN` execution grant alone does not authorize algorithm jobs.
The task records the authenticated submitter even when the graph uses a
scheduler without the login proxy. When the Server requires authentication,
these checks also apply to the default graph space and PD graph spaces with
`auth=false`. This flag defaults to false and does not grant permission to
submit a background task. Submission on a Server with authentication disabled
is unchanged.

### First query after startup

Server initializes the condition-query serializer on its trusted startup thread before
REST and Gremlin accept requests. A first label-filtered Gremlin query must succeed
without a preceding REST graph query, and subsequent REST queries must remain usable.
Gremlin scripts still cannot read restricted system properties such as `java.version`
or disable the security manager.

### Property-query index coverage

For type-compatible values, a global property-index query such as
`g.V().has("name", "alice")` or `g.E().has("weight", 0.5)` requires compatible
indexes on every visible candidate label. A candidate declares all queried non-OLAP
properties; even a label with no records requires coverage. Base edge labels have no
direct records; their indexes can cover sub-labels. An explicit sub-label query
also uses a compatible query-visible parent index when no compatible direct index
exists, while still filtering out sibling sub-labels. Shared OLAP indexes follow the graph read
mode.

With the binary serializer, RocksDB stores each edge label's type and each
sub-label's parent ID. After a restart, a sub-label can still use the parent's
index. Older schema records without a label type load as ordinary edge labels.
Upgrading cannot recover a parent relationship that was never stored.

A parent edge label cannot be removed while a sub-label still refers to it.
This also applies after a schema reload from RocksDB or PD.

| Candidate state | Query behavior |
| --- | --- |
| Every visible candidate has compatible indexes | The query combines the indexed results. Composite and joint index plans may serve different labels in the same query. |
| A visible candidate lacks a compatible index and the values pass the property-type check | The query fails with `NoIndexException`, including when other candidates are hidden or deleting. |
| Every candidate is excluded by visibility | The query returns an empty result, including after those labels' indexes have been removed. |

When query-visible candidates remain, index matching precedes the property-type
check. If at least one index matches but a value fails that check, the query returns
an empty result before complete coverage is checked. If no index matches, it still
raises `NoIndexException`, even for a type-mismatched value.

Normal queries exclude hidden labels and labels in `DELETING` or `UNDELETED`
status. Internal requests that enable `showHidden` or `showDeleting` include the
corresponding labels and still require their indexes. Visibility follows the outer
request when a query is split into subqueries. Each branch checks index state and
complete coverage before opening its backend iterators. If branch construction
fails, the query closes cursors from both the unfinished branch and earlier
branches, preserving the original error. Joint index planning closes unselected
cursors and transfers the selected cursor to the result. This does not provide a
snapshot against concurrent schema changes.

To fix incomplete coverage, specify an indexed label, for example
`g.V().hasLabel("person").has("name", "alice")`, or add indexes compatible with the
query predicates to every candidate label. Explicit-ID lookups and adjacency
filtering do not introduce a global property-index coverage requirement.

For an indexed edge query with disjoint ranges, `range(low, high)` skips
`low` matches once across the combined results. For example,
`g.E().hasLabel("look").has("score", P.outside(20, 60)).range(15, 40)`
returns up to 25 edges even when the window crosses from one range to the
other. The same offset applies when a branch filters edges after fetching
them and the next branch skips entries in an index.

When a multi-label scan splits into label-only branches, the offset
counts individual edges even when one backend entry stores several.
For example, `g.E().hasLabel("friend", "look").range(4, 11)` skips four
matches across both labels and returns up to seven edges. Use an explicit
order when the result order matters.

### Negative label filters

A root query such as `g.V().hasLabel(P.neq("author")).has("city", "Beijing")`
can use property indexes on the remaining visible labels that declare `city`.
The excluded label needs no index. The same rule applies to `g.E()`,
`P.without(...)` and repeated exclusions. The order of adjacent filters does
not matter. Gremlin keeps the filters in place and applies the requested
range or limit after filtering. For paged queries, the backend first limits
the raw page. Filtering can leave a short or empty page. Follow the returned
page token until it is absent or empty.

The planner checks the current schema on each execution. If any eligible
label lacks a compatible index, a non-paged query can use the existing scan
up to its query capacity. This bound counts candidates before filtering,
including rows that do not match. A paged query or a query with capacity disabled
raises `NoIndexException` for incomplete coverage. Paging requires one
compatible index per candidate label. Intersecting multiple indexes for a
single label raises `NotSupportException` during paging. For example, a
query on both `city` and `name` can use a composite secondary index on
those two properties. A backend failure does not trigger a scan retry.

This optimization covers adjacent equality and numeric range comparisons
on distinct single-valued properties. Label-only queries, explicit IDs,
adjacency steps, nested filters and disjunctions retain their existing
behavior. Child edge labels need their own compatible indexes. Shared
parent indexes can include excluded siblings. Hidden or deleting labels
outside the query's visibility do not block paging on other labels.

The capacity bound applies across all index cursors. Each vertex or edge
returned by the backend counts before the Server filters expired records.
The planner skips rebuilding indexes. For a SHARD index, range comparisons
must come last in the matched prefix. For example, an equality on `name`
and a range on `score` can use `(name, score)`. The reverse order cannot
cover both conditions. Pending writes or a lack of usable coverage require
a bounded, non-paged scan. Gremlin jobs with capacity disabled need a
complete index plan and no pending writes to run these queries.

### Predicate and value compatibility

For a SHARD index on `(city, age)` with an integer `age`,
`.has("city", "Beijing").has("age", P.gt(9))` returns the same matches
as a lower bound of `P.gte(10)`. Older versions could skip ages 10 through
36. Inclusive upper bounds on edges could include extra matches from the
same range. For a long edge property, `P.lte(9L)` now matches `P.lt(10L)`.
The correction changes the scan bounds and requires no index rebuild.

Version-specific handling retains negated predicates and filtering barriers where
pushdown would change their meaning. For UUID IDs, local negated filters such as
`hasId(P.not(P.neq(uuid)))` retain the same matches as ID equality. This also applies
when an ID filter stays local beside a property filter that cannot be pushed down. The
complete `HasStep` remains local; string and numeric ID comparisons keep their existing
semantics. `P.typeOf()` runs as a local filter for system and schema properties,
including inside negated or connective predicates. Its type operands are preserved
without schema value conversion. Missing properties do not match, including when the
type predicate is negated. Type filters do not use backend indexes on their own. The new
TinkerPop step APIs are adapted without discarding property metadata.

Named `GValue` predicates retain their bindings when reused or cloned, and
`updateVariable()` applies when the predicate builds subsequent traversals. Explicit
named `limit()`/`range()` bounds have the same count behavior as literal bounds. Local
String ID comparisons retain their leaf semantics inside `not`, `and` and `or`
predicates. Mixed ID collections retain the typed matches of strings, numbers and UUIDs
when a filter stays local; all-string collections keep standard string-ID comparison
behavior. Fractional numeric IDs are not truncated to integer IDs.

Count filtering is only truncated when every predicate branch has a supported bound that
preserves the filter result. Unsupported negated collection or custom predicate branches
keep the complete count, including inside `and` or `or` conditions.

DATE schema properties accept TinkerPop `OffsetDateTime` values for writes and indexed
equality or range queries. Values normalize by instant to the existing `java.util.Date`
millisecond representation; offsets do not change the stored instant, and sub-
millisecond precision is truncated. Existing DATE data needs no migration.

### Counts and transaction visibility

Counts made inside a transaction include that transaction's uncommitted vertex and edge
changes. Only `count()` supports this fallback; other aggregates with uncommitted
changes are rejected. Queries that combine uncommitted changes with pagination, a limit,
or an offset remain unsupported.

Queries and counts select the current transaction version before applying filters. When
an element is removed and re-added with the same ID, the new element shadows the old
updated record, even if only the old record matches the query's label.

A count query that enters an index query path remains unsupported when that index
transaction has uncommitted changes. It reports `Can't do index query when there are
changes in transaction`. This includes indexed-property conditions and label-only
queries on backends that need a label index. Graph-wide and explicit-ID counts can still
use transaction merging without entering that index path.

Unsupported text predicates remain traversal filters. For ordinary GraphStep and
VertexStep extraction, if any condition in a `HasStep` cannot be converted, the whole
step remains local, including its sibling label, ID and property conditions. Count
optimization preserves that filter step. Existing special handling around `match()` and
connective label filters remains part of traversal optimization.

A self-loop contributes two occurrences to a vertex's `bothE()` traversal and one to
each of `outE()`, `inE()` and the graph-wide `E()` traversal. Counts retain these
multiplicities before and after transaction commit, including edge updates.

Count optimization preserves steps that can filter candidates. Resetting an optimized
count traversal permits it to execute again. Query-step equality does not depend on the
result iterator from a previous execution.

A scan in the middle of a traversal is counted once per incoming traverser, including
its bulk. It is not replaced by a single backend count. For example, with three
vertices, `g.V().V().count()` returns `9L`, while `g.V().count()` returns `3L` and
remains eligible for count optimization.

### Read-only application checks

Run these against an existing graph, replacing the label, keys and values with ones
present in that graph. The queries do not write graph or schema data. Use property keys
with the query indexes required by your backend. The `age` example assumes an integer
property; the path example needs an existing outgoing edge.

```groovy
g.V().hasLabel('person').has('name', 'marko').count()
g.V().hasLabel('person').has('age', P.gt(0)).order().by('age').range(0, 2).values('age').toList()
g.V().has('name', 'marko').limit(1).out().limit(1).path().toList()
g.V().has('name', 'marko').limit(1).id().toList()
```

The first result is a numeric count. The second is a list of at most two numeric values
in ascending order. The third is a list of paths; untyped GraphSON represents each path
with `labels` and `objects`. The fourth is a list of graph IDs encoded as scalar values
by GraphSON or GraphBinary; the scalar type follows the graph's ID type.

For Cypher, send this read-only query to `POST
/graphspaces/{graphspace}/graphs/{graph}/cypher`, substituting existing graph data:

```cypher
MATCH (n:person) WHERE n.name = 'marko' RETURN id(n) AS nodeId
```

The response has rows under `result.data`; each row is a map and `nodeId` is a JSON
scalar, not a HugeGraph internal ID class. The Cypher API test covers this shape, nested
IDs and paths.

## HTTP request errors

The supplied WebSocket/HTTP channelizer releases each HTTP request buffer once,
including when a traversal alias is unknown. Such a request returns one HTTP 400, and a
later valid request on the same keep-alive connection receives its own response. This
avoids TinkerPop 3.8.1's duplicate release and second HTTP 500, which could be mistaken
for the next request's response by a connection pool. The correction applies when the
configured channelizer is TinkerPop's standard `WsAndHttpChannelizer`; HugeGraph selects
its compatibility implementation at startup and retains TinkerPop's WebSocket handling.
Custom channelizer classes keep their configured behavior. Unknown aliases still require
the caller to use a graph or traversal-source name exposed by the server.

## REST request metrics

REST counters and histograms use `<route>/<method>/<metric>` keys. The route comes
from the matched resource templates, with parameter names in place of request
values. For example, a vertex lookup uses
`graphspaces/graphspace/graphs/graph/graph/vertices/id/GET/TOTAL_COUNTER` for its
total counter. Equivalent requests share that key even when a parameter matches
a fixed path segment. Requests matched to a resource method retain the HTTP
method, including resource-defined extensions. Requests without a matched
resource method use `_unmatched`.
Their `GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`, and `OPTIONS` methods
retain their names. Other methods share `_other`.

Slow-query log entries use the same matched route for the `path` field. If
no resource method matches, the log keeps the request path for diagnosis.

## REST request admission

The REST worker-load counter increases when a request enters worker-load
admission. The response filter releases that request's count, including when
admission rejects it. Requests on the allowlist and requests stopped before
admission leave the counter unchanged. The
`restserver.max_worker_threads` and `restserver.min_free_memory` settings continue
to control admission rejections with HTTP 503.

## White IP list

With authentication enabled, `white_ip.status=enable` in `rest-server.properties` makes the
Server check the address of each REST request against the white IP list. An administrator fills
the list and turns it on or off with the `/whiteiplist` API. While it is on, requests from other
addresses get HTTP 403, except for `/versions`, `/openapi.json` and `/whiteiplist` itself. The
last one still needs the administrator login, so the list can be corrected from any address.

- HStore: the list and its status are kept in PD and shared by all Servers. A change applies at
  once on the Server that receives it and within about 5 seconds on the others. While PD is
  unreachable, each Server goes on with the last list it read, and changes fail.
  Several Servers can change the list at the same time. A change waits up to 10 seconds for
  another one to end, then it fails and the list stays as it is. If a Server stops in the middle
  of a change, the others can change the list again after at most 30 seconds.
- Other backends: each Server keeps its list in memory, so a change lasts until it restarts.
  `white_ip.list=10.0.0.1,10.0.0.2` sets the list a Server starts with and turns it on.
- `auth.remote_url`: the list of the auth Server applies, whatever the backend. Change it through
  one Server at a time.

The list holds single IPv4 addresses. Behind a proxy or load balancer the Server sees the address
of the proxy instead of the client's. The Gremlin Server port and the static `/swagger-ui` pages
aren't covered.

### Upgrade with HStore

HStore Servers up to 1.7.0 each keep their own list and status in memory. Neither is moved to PD.
An upgraded Server finds no list in PD and doesn't check addresses until the list is set and turned
on again, so Servers can apply different rules during the upgrade.

1. Before the upgrade, save the list of every Server with `GET /whiteiplist` and decide on one list
   for the cluster. The response doesn't say whether the list is on. If it is, a request from an
   address outside the list gets HTTP 403.
2. Check that `rest-server.properties` of every Server has the same value for `white_ip.status`. A
   Server without `white_ip.status=enable` never checks addresses.
3. Upgrade all Servers.
4. Add the addresses with `POST /whiteiplist` and the body
   `{"action": "load", "ips": ["10.0.0.1", "10.0.0.2"]}`. If the list should be on, turn it on with
   `PUT /whiteiplist?status=true` afterwards. Send each request once, to any Server. The others
   follow within about 5 seconds.

Step 4 can also come right after the first Server is upgraded, if both requests go directly to that
Server. Each Server upgraded later then uses the list from its first request on. A Server on the
older version keeps its own list until it restarts.

## Cypher HTTP contracts

### Request forms

The endpoint is `/graphspaces/{graphspace}/graphs/{graph}/cypher`.

| Method and content type | Request | Behavior |
| --- | --- | --- |
| GET | `?cypher=<URL-encoded statement>` | Query-string form works |
| POST `application/json` | Raw Cypher text | Legacy raw-body form works |
| POST `text/plain` | Any body | Rejected with HTTP 415 |
| POST `application/json` | JSON object below | Separate bindings work |

```json
{
  "cypher": "MATCH (n:person) WHERE n.name = $name RETURN n.name",
  "parameters": {"name": "marko"}
}
```

POST bodies containing JSON arrays, strings, numbers, booleans, or null are rejected
with HTTP 400. Malformed JSON objects and trailing tokens are also request errors and do
not fall back to raw Cypher.

For the JSON-object form, `cypher` must be a nonblank string and `parameters`, when
present, must be an object. Omitting `parameters` means an empty map. Missing bindings
produce an execution error; an explicit null value is accepted. Bindings may be named
`id` and `label`. There is a fixed limit of 16 top-level parameters. This Cypher
processor does not support a `maxParameters` configuration setting. Values containing
quotes and newlines remain bound data rather than changing query text.

A Map counts as one top-level parameter. Group related values into one Map and reference
its fields explicitly; the vertex label and required properties must match the graph's
existing schema:

```json
{
  "cypher": "CREATE (n:person {name:$props.name, age:$props.age, city:$props.city}) RETURN n.name",
  "parameters": {"props": {"name": "new-person", "age": 20, "city": "Beijing"}}
}
```

Do not use the shorthand `CREATE (n:person $props)`: the pinned translator does not
assign the bound Map's properties in that path. The parameter limit counts top-level
bindings, not the entries inside a bound Map or a returned Map. A Map containing 17
entries can be bound through one parameter with explicit property references; 17 top-level
bindings are rejected.

The translator's reserved null-marker string `"  cypher.null"` (two leading spaces) is
rejected in binding values, including nested maps and lists, to avoid silently
converting a user string to null. Actual JSON null remains accepted. The same marker in
query literals or stored properties is an existing translator limitation and is outside
this compatibility target. Check the HTTP status and body `status.code`: execution
failures retain HTTP 200 with `status.code` 400 and null result data.

Traversal iteration failures, including Java errors, attempt rollback on the execution
thread and return a terminal failure response. A rollback exception is attached to the
original failure.

### Compatibility coverage

The API fixture uses a strong schema with a `SECONDARY` index on `city` and a `RANGE`
index on `age`. The regression suite covers:

| Area | Covered behavior |
|---|---|
| Reads | Label scans, equality and range predicates, computed regex whole-string matching, boolean combinations, directed one- and two-hop patterns, empty results. |
| Results | Aliases, scalar and node values, nested maps/lists, relationship IDs, path shape, null and missing-property semantics. |
| Aggregation and pagination | `DISTINCT`, `count`/`sum`/`min`/`max`/`avg`, `ORDER BY`, `SKIP`, and `LIMIT`. |
| Parameters | String, number, boolean, null, empty and missing bindings; quote/newline preservation. |
| Writes | Vertex and edge `CREATE`, property `SET`, edge and vertex `DELETE`, with native REST readback. |
| Failures and routing | Invalid syntax, request shape, binding keys, schema values, authentication, and graph routing. |
| Failed writes | A rejected multi-vertex create leaves no residue in later Cypher and native reads. |

Write regressions check persisted state through native REST reads. Applications are not
required to issue native reads after each successful Cypher write.

### Scope and regression sources

Advanced constructs including `MERGE`, `OPTIONAL MATCH`, `WITH`, `UNWIND`, `UNION`, and
variable-length paths are not established by the compatibility coverage described here.
HStore-specific behavior, Bolt, cross-request transactions, external client versions and
performance also require separate validation. This guide does not claim full openCypher
or Neo4j compatibility.

The pinned translator is `org.opencypher.gremlin:translation:1.0.4`. Its translation
behavior defines the limitations documented above.

Long-term regression sources:

- [`CypherApiTest`](../hugegraph-server/hugegraph-test/src/main/java/org/apache/hugegraph/api/CypherApiTest.java)
  covers request forms, schema-aware reads and writes, result shapes,
  authentication and graph routing, and failed-write isolation.
- [`CypherClientTest`](../hugegraph-server/hugegraph-test/src/main/java/org/apache/hugegraph/api/cypher/CypherClientTest.java)
  covers result normalization and HTTP client behavior.
- [`CypherOpProcessorTest`](../hugegraph-server/hugegraph-test/src/main/java/org/apache/hugegraph/opencypher/CypherOpProcessorTest.java)
  covers binding validation and execution failure handling.

## Transaction and graph ownership

Server releases the current thread's graph transactions when a REST request finishes and
when an authenticated context task exits. Cleanup visits every registered graph even
when one graph fails to close, and reports failures. Cleanup explicitly rolls back
unfinished writes, including when `onClose(COMMIT)` was configured, then releases
backend transactions and resets thread-local transaction behavior and listeners.
Applications must commit successful writes before leaving the request/task boundary.
Closing an OLTP traverser preserves the caller's transaction so that the caller can
still commit or roll it back.

The cleanup also applies when schema caches have become cold. Deleting an auth project
or user must remove its associated access or belong edges while preserving unrelated
relationships. The special OLAP vertex path remains separate; negative schema IDs alone
do not identify edges that can be skipped.

Shared schema and element caches retain their invalidation listeners until the graph
closes. Request cleanup releases backend leases while preserving those graph caches and
their schema identity.

Task database workers release their owned task and graph transactions on the worker
thread. A failure while closing one owner must not skip cleanup of other owners or
server-info resources. Cleanup retains the first exception and attaches later cleanup
failures as suppressed exceptions.
For the local Standard scheduler, a deleted task disappears from public lookup after its persisted record is
removed, while its actual execution still counts toward drain until native cleanup finishes; late completion saves from
that owner do not recreate the removed record.

Synchronous task cancellation preserves a transaction already open on its caller,
including uncommitted graph writes. Cancellation still runs the normal completion and
status callbacks, but their default cleanup does not close that existing transaction.
The scheduler closes transactions opened by a cancellation callback when it had no
transaction before starting, and a running task retains its worker owner until that
worker's own cleanup finishes. The caller remains responsible for committing or rolling
back its original transaction.

Graph close attempts auth, scheduler and caller-transaction cleanup separately. If a
scheduler remains registered or the graph reports active transactions, the graph remains
open for a later close attempt. Pending local tasks retain their task database transaction
so they can persist completion before the next close attempt. An incomplete scheduler
drain does not queue transaction cleanup behind that scheduler's blocked worker. Stopping
distributed task dispatch is distinct from completing drain: a timeout does not make
the next close return success.

During Server shutdown, the task manager waits for task workers to finish, then retries
closing graphs retained in its existing scheduler registry before stopping the task
database worker. This gives pending tasks time to persist completion and releases the
task database owner's transactions on that owner's thread. Each retained graph gets one
close attempt per shutdown call. A close failure remains visible and keeps the database
executor available for a later explicit retry; it does not start background recovery.
A terminated cron executor already satisfies the scheduler's dispatch barrier. Every
executor wait, including an explicit retry after a timeout, checks actual termination;
shutdown requested alone is insufficient. Store-close notifications finish before the
shared event executor is stopped.

Once these logical checks pass, graph close releases shared cache listeners, invokes
`provider.close()` and destroys graph locks even if an earlier cleanup step reported an error. The error
remains visible to the caller. Logical graph closure does not prove that a failed
backend native-resource release succeeded; callers must inspect the reported failure
rather than infer physical release from graph state.

Regression sources:

- [`TransactionLifecycleTest`](../hugegraph-server/hugegraph-test/src/main/java/org/apache/hugegraph/auth/TransactionLifecycleTest.java)
  exercises request and authenticated-task ownership and rollback.
- [`StandardTaskSchedulerTxTest`](../hugegraph-server/hugegraph-test/src/main/java/org/apache/hugegraph/task/StandardTaskSchedulerTxTest.java)
  exercises task worker transaction cleanup.
- [`HugeFactoryTest`](../hugegraph-server/hugegraph-test/src/main/java/org/apache/hugegraph/HugeFactoryTest.java)
  exercises graph close failure continuation, distributed drain retry and Server stop
  with a task that outlives the early graph-close attempts.

## Compatibility evidence and deployment checks

Checked-in regression tests define a coverage boundary, not a supported matrix for every
external client, authentication method or backend deployment.

| Path | Regression coverage | Deployment checks still required |
|---|---|---|
| GraphSON | Serializer configuration, MIME selection and wire fixtures. | External client versions, network and authentication combinations. |
| GraphBinary | Shipped Driver configuration, typed results and in-process ID, predicate and element round trips. | External client, network and authentication combinations. |
| Cypher HTTP | Local API harness, result IDs and paths, Basic-auth test client. | Bearer authentication and external REST clients. |

[`GremlinConfigCompatibilityTest`](../hugegraph-server/hugegraph-test/src/main/java/org/apache/hugegraph/unit/config/GremlinConfigCompatibilityTest.java)
contains serializer and configuration regressions. Use the Cypher sources linked above
for API behavior. Keep runtime dependency versions aligned with the root POM and shipped
configuration rather than copying old configuration fragments into a different runtime.

Structure and Process suites exercise TinkerPop behavior on Memory, RocksDB and HStore.
HStore has separate standard-process and feature-test selections.
[`HugeGraphProviderLifecycleTest`](../hugegraph-server/hugegraph-test/src/main/java/org/apache/hugegraph/tinkerpop/HugeGraphProviderLifecycleTest.java)
checks backend cleanup and graph reopening. The test selections and setup are
maintained in the [test POM](../hugegraph-server/hugegraph-test/pom.xml),
[Server CI](../.github/workflows/server-ci.yml) and
[PD/Store CI](../.github/workflows/pd-store-ci.yml).

Inspect executed tests for the backend and protocols used by the deployment. Selected
Structure or Process suites must execute tests; an all-skipped report is not
compatibility evidence. Run the read-only application examples against representative
existing data and validate the serializers, client versions and authentication
combinations actually used by the application.

## Vertex and edge caches across HStore Servers

Each Server can keep vertices and edge query results in its own cache. A commit updates
only the caches of the Server that made it. On a backend with shared storage, such as
HStore or HBase, another Server could then work with an old copy until its own entry
expires. `vertex.cache_expire` and `edge.cache_expire` are 600 seconds by default. An old
copy has three effects:

- A lost update. A Server that changes one property writes the whole vertex or edge back.
  If it starts from an old copy in its cache, the change that another Server made before is
  lost in the shared storage, although both requests succeeded.
- A lost index entry. When a query by property finds the new index entry but the cached
  vertex still has the old value, the Server takes the entry for a leftover and removes it
  from the shared storage. Queries by that property then miss the vertex on every Server
  until the index is rebuilt.
- An old read. The Server returns the old value of an updated or deleted element.

For these reasons each of the two caches is off on such a backend, unless its capacity
(`vertex.cache_capacity`, `edge.cache_capacity`) is set. Every read then goes to storage.
RocksDB and the memory backend keep their defaults.

Older versions have both caches on by default. If several Servers of such a version used
the same graph, rebuild its indexes after all Servers are upgraded. This is also needed if
only one of them wrote to it, because the others remove entries when they query by an
index. A lost update cannot be restored.

During a rolling upgrade the old Servers can still keep old copies. Cache RPC does not help
with 1.7.0, because a 1.7.0 Server cannot read the ids in the messages of this version. Set
both capacities to 0 on the old Servers and restart them before the upgrade, or stop all
Servers first. The place is the properties file of each graph, and `rest-server.properties`
for graphs created through the API.

Set the capacities and restart the Server to turn the caches on again when only one Server
uses the storage. With several Servers keep them off. The following settings only shorten
the time in which an old value can be read, and an index entry or an update can still be
lost in that time:

- `vertex.cache_expire` and `edge.cache_expire`: an entry is dropped this many seconds
  after it was cached, or up to 30 seconds later, because expired entries are removed
  every 30 seconds. 0 means that it never expires.
- `rpc.server_host`, `rpc.server_port` and `rpc.remote_url`: with cache RPC between all
  Servers a commit also clears the entries on the others. These messages are asynchronous
  and are not acknowledged, so an old value can still be read for a short time. It stays
  until the entry expires if a message is lost, or if it arrives while the other Server
  puts an older read into its cache. A Server sends the messages also when its own caches
  are off, because another Server can have them on.

## Cache RPC graph lifecycle

When cache RPC is enabled and a backend declares shared storage, Server registers both
graph and schema cache notifiers for graphs loaded during startup and graphs created or
loaded later. A new graph's RPC registration must succeed before its local publication.
Graph services use the graph space and graph name together as their service identity.
PD deletion and startup coordinate RPC removal for the same graph instance. Startup does not
register an owner whose RPC removal is pending, even after its placement-event token is consumed,
and checks logical closure under the actual owner's RPC lifecycle monitor before registration.
Any retained provider configuration must be unregistered before startup can export services;
a cleanup failure fails startup instead of re-exporting that owner. Graph clearing, task drains
and full graph close remain outside this RPC publication gate.

Internal graph loading registers RPC services in Server's administrative scope and
restores the caller's identity afterward. Direct registration and cleanup remain
administrative operations.

Successful graph close releases that graph's notifier listeners, providers and consumer
proxies. A failed task drain during ordinary close or non-clearing local removal retains
the owner and its RPC resources. In PD-enabled deployments, RPC cleanup failures during
graph DELETE retain the local owner and bindings for retry; partial cleanup does not imply
a healthy service. This DELETE path first closes task admission and drains local executions,
then cleans up RPC before metadata deletion and backend clearing. A failed drain or RPC
cleanup can be retried with the same DELETE. Logical graph closure fences access before
all resource cleanup completes. Any close failure retains the local owner and bindings;
retrying the same DELETE retries cleanup without repeating backend clearing. A completed clear
is remembered for that exact graph instance even if an external idle transaction delays close;
retry after that transaction exits. A replacement graph with the same name is cleared independently.
A graph closed by a non-clearing removal has no successful-clear certificate. A later clearing DELETE
refuses that closed owner and keeps its binding, rather than reporting success while old backend data remains.
Raft provider, node and an owned listener are closed independently. The first fatal Java Error takes
priority over ordinary close failures; otherwise the first failure is retained. Other failures are
reported as suppressed, with a repeated reference to the primary failure ignored.
A graph using Server's shared Raft listener closes
only its own node. Server releases that listener and its address registration on shutdown;
deleting one graph keeps the listener available to other local graphs. An interrupted node
join retains the graph owner and interrupt status so a later DELETE can finish cleanup.
The context's backend, snapshot and optional read-index executors stop after node join and
drain queued work before close completes. Their wait uses `task.wait_timeout`; timeout or
interruption retains the graph for retry without cancelling queued operations.
RPC cleanup can start before graph close finishes. Clearing PD DELETE unregisters RPC before
metadata removal and backend clear. Factory, binding and quota removal require a successful graph close;
a failed close retains their owner even if its RPC services have already been unregistered.
One failing graph does not prevent other graphs in a PD removal batch from being processed.
Fatal Java Errors retain their original identity and
propagate out of the removal batch. Failures after backend clearing do not undo deletion;
retries do not restore deleted data or placement metadata.

For local deletion without PD, backend clearing precedes RPC cleanup during graph close.
A close failure retains the same local graph, factory identity and configuration for DELETE retry,
even when access has already been fenced by logical closure. Only a successful clear by that
instance's local drop permits retry to skip clearing and finish its retained resource cleanup.
An ordinary close does not provide that certificate. A failure before clearing keeps the open
owner's existing RPC services. A later cleanup failure does not preserve or restore deleted data.

Failed creation or local loading closes the candidate in Server's administrative scope.
If rollback close fails, Server retains the local owner and factory identity for cleanup retry.
Retained failed candidates are excluded from RPC startup even while they are still open.
An old graph's cleanup cannot remove or re-export a replacement graph's services.
A PD graph-add notification blocked by an existing owner is coalesced until that owner is
released, including when independent watches deliver the new ADD before the old REMOVE.
Duplicate ADD notifications alone keep the healthy owner. Server consumes the PD acknowledgement
of its own local graph creation without retaining a replacement ADD unless that exact owner already
has failed peer cleanup; the existing cleanup retry takes priority. A healthy creation acknowledgement
cannot republish the graph during a later reload. After removal, Server rereads the latest configuration;
a missing configuration creates nothing. Reload consumes pending ADDs only after each old owner is
successfully removed, then loads current metadata together instead of replaying ADDs during removal.
After a peer removal fails, a later same-name PD add retries non-clearing cleanup of that exact
owner before loading its replacement. Another cleanup failure keeps the owner for the next add
or normal reload; no background retry is scheduled. A replacement load failure is logged and
remains pending for a later add or normal reload. The completed old-owner DELETE still succeeds.
Events queued for a closed notifier are ignored; an RPC request already sent cannot be recalled.

Cache RPC uses the configured peer addresses; local provider export does not establish
that every remote consumer connection is ready. Notifications are asynchronous, and
connection or delivery failures are logged. This lifecycle handling does not provide
acknowledged delivery or a distributed cache consistency protocol. Validate actual DML
and cache behavior against the deployment's shared backend and topology.

Peer addresses may use host names. Server checks them again every 10 seconds, so it uses a
changed address once the DNS cache of the JVM (30 seconds by default) expires. When a lookup
fails, it keeps the last known addresses. It connects to every address of a name, so give each
peer a name that resolves only to that Server.

## HStore index lookups

When a Server fetches vertices or edges by IDs returned from an index, it reads
the batch from HStore. This keeps a stale local value from triggering cleanup
of a valid shared index entry. A warm index query may therefore read more data
from Store. Direct ID and adjacency queries still use local caches and can
return older values after another Server commits. Rebuild affected indexes
if entries were already lost before the upgrade.

## Schema caches across HStore Servers

With HStore, each Server keeps the schema of a graph in memory and never expires it.
The schema itself is stored in PD. After a Server writes a schema change to PD, it
queues a clear event for that graph; every other Server drops what it cached when it
receives the event and reads PD on the next use.

What a deployment can rely on once every Server runs this version:

- Every committed schema change queues a notification after its write: creating, updating and
  removing property keys, labels and index labels, the status changes made by index and
  label jobs, and clearing or truncating a graph. A removal is published whatever
  `task.sync_deletion` is set to.
- Normal change notifications on the same Server share one scheduled clear per
  `(graphSpace, graph)`. The first change schedules it after 1 second without an
  immediate broadcast; later changes do not replace or postpone that callback. They
  can still join the same clear until its callback removes the window. A shared
  scheduler or a slow PD call can therefore extend both the effective batching window
  and propagation latency; retries and watch delivery can add more time. A change
  after the window is removed, including during publication, schedules another clear.
  Local cache updates and invalidation still happen immediately. Different Servers
  batch independently, and one long-running script can span several windows.
- A schema change that fails after it changed part of what PD stores is published
  too. The Server that made it drops its own copy of that element, and the caller
  still gets the error.
- A Server whose PD watch was down drops all its cached schema when the watch is back,
  for example after a PD restart or a PD leader change. Events published in between
  are not replayed, and this is how they are made up for.
- A value read from PD before a clear is never cached after that clear.
- A clear event that could not be published does not fail the schema change, because
  the change is already committed. The Server publishes it again after 1 second, then
  with a delay that doubles up to 30 seconds, and at once when its PD watch is back.
  Each Server also publishes once, without batching, when it opens a graph, which
  covers a Server that stopped between a schema write and its event.

Each event makes the other Servers load the whole schema of that graph again on their
next read by name. Batching reduces repeated reloads during bursts, at the cost of
delaying visibility on other Servers, including for an isolated edit. Monitor read
latency and PD load during large schema changes; a successful schema change does not
guarantee that other requests stay within their configured timeouts.

What it does not provide:

- Writes during index creation. A Server learns about a new index when it handles the
  event for the label that owns the index. A vertex or edge write that such a Server
  prepared before that, and that reaches storage after the index build has read that
  part of the label, is missing from the index. Normally this is a write in flight for
  a few milliseconds without batching; the notification window also extends it.
  It can be longer on a Server whose PD watch is down while the index is created.
  Batching provides no index-completeness guarantee. For a complete index, stop
  writes to the label and drain in-flight writes, wait for the create or rebuild
  task to succeed, then verify on every write-serving Server that the index and its
  association with the base label are visible before resuming writes. Do not replace
  that verification with a fixed wait.
- Two Servers changing the same schema element at the same time. An update writes the
  whole element, so one of the two changes can be lost. Send schema changes for one
  element to the same Server, and wait for each to return before sending the next.
  Pin these requests to that Server: one client behind a load balancer can still reach
  different Servers before a previous change has propagated. Before moving schema
  writes to another Server, verify that it reads the previously committed schema.
- A Server that stops for good between a schema write and its event, including while
  the event waits for its scheduled clear. The other Servers keep what they cached
  until the next schema change of that graph or their next watch restart.
- A Server that cannot reach PD keeps serving its cached schema until it reconnects.
- A PD watch that dies without an error is noticed only when another PD call from that
  Server fails.
- A PD watch that ends with an error the PD client does not retry, such as
  `UNAUTHENTICATED`, `PERMISSION_DENIED` or `UNIMPLEMENTED`, is not started again. The
  Server logs the stopped watch at ERROR level and keeps its cached schema until it is
  restarted. PD does not answer a watch with these codes itself; they come from the
  gRPC layer, for example from a proxy between Server and PD.
- With the etcd meta driver the watch does not report restarts. A Server then does
  not drop its caches after a watch restart, and a failed publish is sent again by the
  timed retry only.

A Server on an older version publishes nothing on update, so finish upgrading every
Server before relying on this. Index entries skipped by an older version stay missing:
rebuild indexes that were created on a cluster with several Servers.

## Logout across Servers

Logout revokes one login. Other logins of the same user remain valid. HStore keeps the
revocation in PD. Other backends use the auth graph (`auth.graph_store`). A fresh auth
server checks that shared store on first use, including after a restart.

Auth servers still check the signature and expiration on every token validation. After
a successful lookup they can reuse the result for up to 30 seconds from the start of
the lookup, or less if `auth.cache_expire` is shorter. Repeated requests do not extend
the window. Set `auth.cache_capacity` or `auth.cache_expire` to zero to disable this
reuse. Logout evicts the entry locally. Another server may continue to accept the
login during the window. Storage lag can add to this delay.

A cached check can remain usable during a storage outage. When a lookup is required,
a failed read fails the request. If logout fails, retry it. A 401 can mean the login
was already revoked. With `auth.remote_url`, the client Server still calls the remote
auth server. Only the shared storage lookup is cached there.

Set the same `auth.token_secret`, at least 32 bytes, on every Server that stores or reads the
records, in the properties file of the auth graph (`conf/graphs/hugegraph.properties` by
default). With the container image, set `HG_SERVER_AUTH_TOKEN_SECRET` instead, because the
image writes that file at each start. Without a configured secret, each start creates a new
random one, and all users have to log in again.

Upgrade order:

- A Server on an older version neither writes nor reads the records. During a rolling
  upgrade, a logout can take effect on only some Servers. Finish the upgrade on every
  Server before relying on it. Repeat a logout that an older Server handled, or set a new
  secret.
- With `auth.remote_url`, upgrade all auth servers first. Requests with a token can fail on
  an upgraded Server while its auth server is on an older version. Even in this order, a
  Server that uses the auth servers and is not upgraded yet can accept a token for up to
  `auth.cache_expire` (10 minutes by default) after its logout.

Operational limits:

- PD leader changes and replica lag can delay propagation beyond the cache window.
  With Raft, logout checks use the existing `raft.safe_read` setting. When it is off,
  a lagging replica can return stale data. The cache lifetime does not bound that lag.
- Logout does not close an open WebSocket connection.
- HStore keeps logout records in PD, separate from graph data. Other backends keep
  them in the auth graph (`hugegraph` by default). Clearing that graph deletes the
  records. Restoring an older snapshot can also lose recent logouts. Treat either
  operation as an authentication reset. Pause traffic, rotate `auth.token_secret`
  on all Servers and restart them before resuming traffic. All users must log in again.

## Deleting a graph with local tasks

Stop application writes before deletion and keep them stopped during retries. The local
scheduler closes task admission and waits for actual executions, cancellation callbacks
and their transaction cleanup before data or metadata is removed. If draining times out,
the graph stays registered with its data and configuration, but task admission remains
closed: new asynchronous tasks are rejected even after the existing owners exit. Keep
application writes stopped and retry deletion after those owners exit. If no destructive
cleanup has begun, restart the Server to resume task admission instead of completing
the deletion. Closing the scheduler alone leaves unstarted persistent work in storage.

This is a local shutdown guarantee. For a graph shared by several Servers, stop writes
and tasks on every Server before deletion; notification delivery is not a cluster-wide
barrier. Do not recreate the same graph name until deletion finishes. Use a restart for
configuration changes rather than hot reload, whose recovery is handled separately.
Deletion is not transactional: a failure after destructive cleanup needs operator
inspection, and retry does not restore removed data. An owner-cleanup failure must not
be treated as a successful drain; inspect it instead of force-removing the scheduler.

## Local loading ownership

Server keeps ordinary import ownership in memory on each graph instance. The first
owner changes NONE to LOADING; releasing one owner leaves LOADING while others are
active, and the last release restores NONE. Manual LOADING, RESTORING and MERGING
cannot be adopted. Original enum setters reject every request while owners are active,
including bare LOADING; their original behavior remains available without active owners.

`GET /graphspaces/{space}/graphs/{graph}/mode/owners` returns
`{"protocol":1,"instance":"<UUID>","epoch":0,"revision":0}`. This response is illustrative;
recovery must use the actual values returned by the latest GET. `PUT` on that path accepts
`{"action":"acquire","instance":"<UUID>","epoch":0,"token":"<import UUID>"}`;
`release` uses the same tuple. Receipts echo protocol/instance/epoch/token and return
`state` (`active` or `released`) and the effective `mode`. Both operations use existing
graph-owner/STATUS WRITE permissions; the authenticated principal owns the token.
Each live graph admits at most 1024 concurrent owners. At that limit, a new owner
receives HTTP 409 without changing state; existing-owner retries, release and
administrator recovery remain available. Releasing an owner frees a slot.
The request principal is also bound for graphs opened without the authentication proxy.
Each new acquire, actual release and successful recovery writes an INFO audit entry
with the graph name, graph instance, previous/resulting mode, epoch and owner counts. Idempotent
retries do not add entries. These audit entries omit tokens and authenticated principal values.

Keep one tuple and identity for the whole import attempt, including uncertain acquire
outcomes. Release after that import's workers stop. Acquire/release retries are
idempotent. An unknown release cancels a late acquire; a released handle cannot be
reused. Terminal records are bounded to 1024 per epoch. Epoch advancement retains
active old handles and permanently retires all other old handles. An initial
acquire prepared before epoch advancement can therefore be rejected even if it
never became active. The client must not automatically refresh that retired handle:
a new token could undo a prior cancellation or administrator recovery. After a
terminal acquire rejection, stop and drain that import attempt before creating a
fresh Loader context to retry.

This protection coordinates Loader processes connected directly to the same stable
Server and graph instance. It does not fence ordinary data requests across load
balancers, node failover, graph replacement or Server restart. There is no automatic
expiry: after kill -9 or permanent disconnection, stop the import and its in-flight
writes before retrying release with the same handle and identity. If that handle is
lost, an administrator can recover without that token:

1. Stop every related import and drain its in-flight writes. Keep ordinary writers
   stopped too; the owner protocol does not fence graph data requests.
2. Read the current instance, epoch and revision from the owners endpoint on the same Server.
3. Send `PUT` to that endpoint with
   `{"action":"recover","instance":"<UUID>","epoch":0,"revision":0,"confirm":"I'm sure all imports have stopped"}`.

Recovery requires the authenticated global administrator role even when graph-space
permission checks are disabled; a proxied graph also enforces administrator permission.
With Server authentication disabled, the existing trusted anonymous administrator semantics apply.
Recovery also requires the exact current instance/epoch/revision and explicit confirmation. It clears owners, advances the epoch and returns NONE;
late acquire/release requests from the retired epoch cannot register an owner again.
The receipt contains the new epoch and `state: recovered`, without tokens. A stale
recovery request returns a conflict and cannot clear an import started in a newer
epoch. Owner registration/release and every successful enum mode write advance the
revision, including a write of the current mode. Either operation after inspection
therefore rejects the stale recovery request even within the same epoch. After an uncertain result, inspect current state rather than blindly
retrying with a newly fetched epoch/revision. This operation does not stop or drain imports itself.

The same recovery procedure can reset manual RESTORING or MERGING after that work
has stopped and drained; restore completion keeps its historical RESTORING mode.
Before ordinary import on an owner-capable Server, explicitly recover or set NONE
only after inspecting the completed work and confirming there are no active imports.
Expected loading-owner and manual-mode conflicts return HTTP 409; invalid requests
return 400 and unauthorized recovery is rejected by the authentication layer.

Loaders retain historical ordinary-import and restore behavior with Servers that do
not provide this API. Concurrent owner protection applies only when this API is
supported; RESTORING keeps its existing enum mode path.

## Graph-space storage reporting and removal

PD refreshes graph-space usage from Store heartbeat statistics, counting the leader
copy of each partition. Usage is approximate and advances on the quota check cycle;
it is not a synchronous count of every write. Changing a storage limit preserves
the latest usage, and a space with no remaining graphs reports zero on the next cycle.
PD stores limits in GB and usage in KB. Usage refreshes update only usage and preserve
concurrent limit changes across the REST, gRPC and quota-check service instances.

Server graph-space responses retain the integer GB `storage_used` field and add
`storage_used_kb` for consumers that need to display usage below one GB. The
`storage_percent` ratio is calculated from that precise usage, without rounding it
to whole percentage points. Older clients can continue reading `storage_used`.
Older Servers, including 1.7, preserve the additional `storage_used_kb` field as a
string when rewriting a space. This Server accepts both its integer and string
forms, allowing metadata to survive a rolling upgrade or rollback and re-upgrade.
Missing, negative or invalid precision values fall back to the original GB usage.

Older PD quota cycles stored some `storage_limit` values in KB. These untagged
records are not automatically converted: the same number could be a legitimate GB
quota. After **all PD replicas** are upgraded, an administrator can normalize each
affected space with one ordinary Server `PUT /graphspaces/{name}` update. First read
the current **Server** space configuration, then submit the unchanged quotas,
including its `storage_limit` in GB and existing compute limits, using the update
format below. Do not copy or divide the raw PD limit to infer the intended quota.
This rewrites the PD limit in GB while preserving usage; it is an explicit
configuration write, not a required automatic migration. Until then PD
`GET /graph-spaces` can report mixed limit units. Storage enforcement reads the
Server configuration and is unaffected by the stale PD reporting field.

Each Server refreshes its cached graph-space configuration on metadata ADD and
UPDATE notifications. This includes quota edits, whose REST path can emit ADD for
an existing space. Notifications carry the space name; the receiver reads current
metadata so delayed or repeated events do not restore earlier limits. Refresh follows
asynchronous metadata delivery, not a synchronous consistency guarantee. Upgrade all
Server replicas to receive these refreshes when requests are routed among them.

After a graph space is deleted, each Server evicts its cached space and service
entries on the metadata removal event. Peers do not repeat destructive backend
cleanup or delete shared metadata when handling that notification. A delayed event
for a name already recreated in metadata refreshes the space from metadata and evicts
its old service cache, so callers see the recreated configuration. Refreshes and
cache misses retry when a local space change completes during the read, including
graph and service counter updates. Older reads cannot replace a newer local quota
or counter, or return a discarded snapshot after local creation or deletion.

New graph spaces, including a newly bootstrapped `DEFAULT` space, use finite
resource defaults: 128 CPU cores, 128 GB memory, 128 compute CPU cores, 128 GB
compute memory, 10240 GB storage, 100 graphs and 100 roles. Existing graph-space
configurations are preserved on restart; this change does not migrate their quotas.
For `POST /graphspaces`, omitted compute limits are stored as `0`, meaning continuously
inherit the space's CPU and memory limits. Zero is neither unlimited nor a zero-sized
allocation. A request for 4 cores / 8 GB without compute fields therefore has effective
compute limits of 4 cores / 8 GB; after updating CPU/memory to 8 cores / 16 GB, compute
also becomes 8 cores / 16 GB. Omitting all resource fields gives effective limits of
128 cores / 128 GB for both. Explicit positive compute values remain independent.
`PUT /graphspaces/{name}` with `action=update` preserves omitted compute fields;
explicit `compute_cpu_limit: 0` or `compute_memory_limit: 0` restores inheritance for
that field. Responses retain the raw zero marker so editing clients can preserve it.
The bootstrapped `DEFAULT` space keeps explicit compute limits of 128 cores / 128 GB;
existing positive compute limits are not converted to inheritance.
Upgrade the Java client together with the Server before sending partial space
updates. The client must preserve the distinction between omitted fields and explicit zeros.
Older clients send zero for omitted compute fields; the new Server interprets an
explicit zero as restoring inheritance and cannot distinguish that from an omitted
SDK property. Until clients are upgraded, use read-modify-write and explicitly send
the current compute limits to preserve independent positive values.
When OLTP and OLAP share a Kubernetes namespace, their quotas are added together;
separate namespaces receive the respective resource limits.

The graph-count limit is enforced: after 100 graphs, creating another graph fails with
`reach graph limit`. Storage enforcement reads Server configuration under
`HUGEGRAPH/<pd.server-cluster>/GRAPHSPACE/CONF/`. Set `pd.server-cluster` in every PD
node's `conf/application.yml` to the Server `cluster` in `rest-server.properties`.
The PD setting defaults to `hg` for compatibility; the Server default is `hg-test`,
so deployments using that default must set `pd.server-cluster: hg-test`. This is a
metadata namespace, not the numeric `pd.cluster_id`. Changing it does not migrate
existing metadata or modify the Server configuration. When usage exceeds the
configured storage limit, PD marks the space's graphs
`ReadOnly`; the next check restores `ReadWrite` once usage is within the limit.
CPU and memory limits configure Kubernetes namespace quotas when `server.use_k8s=true`;
they do not impose process limits in other deployments.

Deleting a graph space also removes its exact PD storage-limit/usage record after
all its graphs have been removed. An empty space that still exists retains its limit
and reports zero usage. Cleanup is idempotent; if PD cleanup fails, the Server keeps
the space configuration and list entry, and reports the failure so deletion can be
retried. By that stage, graphs, graph-space authorization, schema templates and
services have already been cleared. This is not a transaction: retrying does not
restore any of those resources. PD rejects cleanup while the space still has graph
metadata and rechecks current graphs before recreating a missing usage record, so an
older quota collection cannot recreate a deleted space's statistics. This does not
purge records left by deletions before the upgrade. Upgrade PD before Server: older
PD versions do not implement the new `DeleteGraphSpace` RPC. An `UNIMPLEMENTED`
response arrives after the clearing steps above, retains the remaining space
configuration/list entry, and prevents completion until all PD nodes are upgraded.
Do not start space deletion during a Server-first rolling upgrade before PD
supports this RPC. No unsupported-RPC response silently skips statistics cleanup.
This cleanup does not serialize graph
creation with space deletion across Server replicas; avoid creating graphs in a space
while deleting it.

If cleanup is refused, the Server response includes the PD reason, remaining
record count and up to ten PD graph names (each limited to 128 characters).
Inspect PD's authenticated `GET /v1/partitionsAndStats` diagnostic endpoint. The
keys of its `partitions` object retain every full PD graph identifier, including
records with no partitions. This supplies the full names omitted or truncated in
the bounded error message. `GET /v1/graphs` lists only `/g` records and is not a
complete inventory for this check: schema `/m` records can also block cleanup.
Compare all matching identifiers with the Server's graph configuration. For
example, `shop/old/g` and `shop/old/m` belong to graph `old` in space `shop`, with
data and schema backend suffixes respectively. Earlier failed graph drops can
leave a PD record after its Server configuration is gone;
retrying space deletion alone does not remove that record.

Confirm ownership and any data that must be retained before recovery. For a
confirmed obsolete graph, use the normal Server graph APIs to recreate the
missing graph configuration with its original space, graph name and backend,
then drop that graph normally and retry space deletion. A graph owned by another
Server must be removed through that owner instead. The cleanup operation does
not guess ownership or delete remaining graph data automatically.

An administrator can raise limits with `PUT /graphspaces/DEFAULT`, for example:

```json
{"action":"update","update":{"name":"DEFAULT","max_graph_number":200,"max_role_number":100,
"cpu_limit":128,"memory_limit":128,"storage_limit":20480}}
```

Read the current space first and preserve the fields that are not being changed. The
example raises graph count to 200 and storage to 20480 GB. This changes configuration;
it does not remove existing graphs or migrate other spaces.

For resource paths, graph aliases and asynchronous Gremlin examples, see
[REST API usage](rest-api-usage.md).

## Rebuild jobs for schema labels

Rebuild existing labels with `PUT /graphspaces/{space}/graphs/{graph}/jobs/rebuild/`
followed by `vertexlabels/{name}`, `edgelabels/{name}` or `indexlabels/{name}`.
Successful submissions return HTTP 202 with a non-null `task_id`; poll the
corresponding graph's `/tasks/{task_id}` endpoint until completion.

A missing label returns HTTP 404 and identifies the missing schema name.
No rebuild task is submitted for a missing label. Recreate the intended schema
or correct the label name before retrying. This also handles a label removed
before its builder can schedule the rebuild.

## Create a graph with a copied schema

With Server API version 0.73 or newer,
`POST /graphspaces/{space}/graphs/{target}/schema-clone?source={source}` creates a
new graph in the same graph space and synchronously copies the source's property
keys, vertex labels, and indexes. Sources with any edge label are rejected before
creating the target: some schema stores do not preserve the hierarchy metadata
needed to copy edge labels safely. The JSON body may contain a
`nickname` string. HTTP 201 confirms schema copying completed; graph vertices and
edges are not copied. Stop changes to the source schema for the duration of the
operation. If copying fails after graph creation, the target may be visible with a
partial schema. Inspect it and remove it explicitly before retrying. This API is
absent from older Server versions; clients must not substitute configuration-only
`clone_graph_name` and claim a schema copy succeeded.
