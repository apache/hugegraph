# Groovy script policies

Server and Store use `policy` by default. The JVM reads
`hugegraph.script.security.mode` once at startup.

| Mode | Behavior |
| --- | --- |
| `policy` (default) | Apply script policies. Startup rejects an installed SecurityManager. |
| `legacy` | Use the previous Groovy execution paths and authorization. |

Only these two values are accepted. Use `-Dhugegraph.script.security.mode=policy`
to select the default explicitly. The Server launcher flag `-s false` leaves
script policies enabled.

## Upgrade checklist

1. Test a Server and Store on [Java 17](../BUILDING.md) with your production
   drivers, serializers, plugins, queries, jobs and Store filters. Remove JVM
   options that install a SecurityManager. Check startup on the exact runtime
   you will deploy because the policy verifies method signatures.
2. Migrate callers using the examples below. Check role assignments, Session
   transactions and timeouts. Review [protocol and extension boundaries](#protocol-and-extension-boundaries)
   if you use custom codecs or Cypher plugin `CALL` procedures.
3. Roll out to a small set of instances first. Check the effective mode on
   every Server and Store, including forwarding targets. Verify a read, a write
   and a completed job with the intended accounts before switching traffic.
   With Helm, [upgrade all Server Pods](../../helm/hugegraph/README.md#upgrade-and-verify)
   before running `helm test`.
4. **Temporary rollback.** Add `-Dhugegraph.script.security.mode=legacy` to
   each affected Server and Store, preserving heap flags and other JVM options.
   Keep the Server security check enabled (`-s true`) and restart all affected
   instances. Legacy mode removes the new script restrictions. Limit access
   until migration is complete, then remove the override and restart.

<details>
<summary>Where to set the rollback option</summary>

- **Packaged Server and Store.** When `JAVA_OPTIONS` is unset or empty, pass
  the flag through `-j` to `bin/start-hugegraph.sh` or `bin/start-hugegraph-store.sh`.
  A nonempty `JAVA_OPTIONS` overrides `-j` and skips automatic heap sizing.
  In that case, add the flag to the existing `JAVA_OPTIONS` value.
- **Docker.** Both entrypoints pass `JAVA_OPTS` through `-j`. Update the
  affected services and recreate their containers.
- **Helm.** Update `server.javaOpts` and `store.javaOpts` as applicable and
  roll out the change. The chart rejects `JAVA_OPTS` and `JAVA_OPTIONS` in `extraEnv`.

A Docker `JAVA_OPTS` override or a nonempty Helm `javaOpts` value replaces
the image's `JAVA_OPTS`. Include any image defaults you need to keep.

</details>

### Migrate callers

For a synchronous `POST /gremlin`, bind `g` to the traversal source for the
selected graph. For example, to count vertices in `DEFAULT-hugegraph`, send
the following JSON body.

```json
{"gremlin":"g.V().count()","aliases":{"g":"__g_DEFAULT-hugegraph"}}
```

| Existing use | Policy-compatible approach |
| --- | --- |
| `graph.traversal().V()` | Start with `g.V()`. Use `valueMap()` for values or `propertyMap()` for properties. |
| `graph.addVertex(...)` | Use `g.addV('person').property('name', 'alice').iterate()` for a matching schema. |
| `graph.authManager()` | Use the REST management APIs for accounts, groups and roles, even as an administrator. |
| Thread controls and arbitrary Java calls | Move orchestration into the client. |

Supply an ID if the label requires one. Use `addE()` for edges. Store filters
operate on `element` and cannot run traversals.

**Outside a Session**, omit a trailing `graph.tx().commit()` or `g.tx().commit()`.
Use `iterate()` for writes that return no data. Server
[commits successful HTTP requests before serialization](../gremlin-rest-execution.md#preserved-behavior).

**Use a Session** for explicit commit or rollback across requests. With
authentication, resend the aliases on every request, including commit and
rollback. Authorization runs before saved bindings are restored.

Grant Gremlin EXECUTE for each selected graph in addition to the data
permissions required by the query. Even scalar expressions require EXECUTE.
A synchronous request without aliases requires EXECUTE on every
registered graph. Missing execution rights produce HTTP 403 or Gremlin FORBIDDEN.

For `POST /graphspaces/DEFAULT/graphs/hugegraph/jobs/gremlin`, send just
`{"gremlin":"g.V().count()"}`. Omit aliases because the URL selects the graph.
The caller needs EXECUTE and task submission rights. Poll
`GET /graphspaces/DEFAULT/graphs/hugegraph/tasks/{task_id}` for a terminal
`task_status` (`success`, `failed` or `cancelled`) and check `task_result`.
HTTP 201 confirms submission only.

### Check timeouts

- **Synchronous Gremlin** uses `evaluationTimeout` in `conf/gremlin-server.yaml`
  in milliseconds. Values from 1 through 30000 are preserved. At startup,
  Server warns and uses 30000 for values at or below zero or above 30000,
  including a 60000 ms setting.
- [Asynchronous Gremlin jobs](#migrating-scheduled-queries) use
  `task.gremlin_timeout` in seconds per graph. The default is 300 and the
  range is 1–86400 inclusive.

The five-second client compilation limit is separate. Raising the job timeout
does not extend synchronous requests or change `task.wait_timeout`.

## Startup and execution profiles

In `policy` mode, Server and Store allow up to 120 seconds to compile the
fixed startup probe while Groovy loads its classes. The startup log records
the profile, outcome, elapsed time in milliseconds and compilation limit.
Client scripts and the negative probe retain the five-second compilation
limit. The policy must reject the negative probe at compile time. A successful
compilation, a timeout, an overloaded compiler or an unrelated compilation
error fails initialization.

The policies cover three execution profiles:

- `QUERY`: Gremlin requests and jobs, including authorized schema operations.
- `SCHEMA`: schema template execution through the existing SchemaManager builders.
- `STORE_FILTER`: Store scan conditions with a restricted `element` view and local data processing.

Policy checks cover compilation, permitted method signatures, bindings, results,
and execution budgets. Ordinary graph authorization remains active. Session
requests retain their transaction handling and supported data values. Unsupported
constructs fail with a script policy error. The policy mode has not been qualified as a
replacement for every deployment security control.

## Reading properties and traversing edges

In query scripts and Gremlin bytecode, `g.V().propertyMap('name')` maps
each key to a list of vertex properties. For edges, `g.E().propertyMap('weight')`
maps each key to a single property. Omit the keys to return all properties.
The same result shape is preserved inside `project('p').by(__.propertyMap())`.
Use `valueMap()` when you only need values.

Queries can use `g.V().toE(OUT, 'knows').toV(IN)` with either short or qualified
directions such as `Direction.OUT`. Use the qualified form when a script
binding has the same name as a direction. To pair each name with its
position in the result list, use `g.V().values('name').fold().index()`.

## Migrating scheduled queries

The `task.gremlin_timeout` budget starts on the worker before script evaluation
and includes lazy result consumption. Queue time is excluded. When the job
reaches its own deadline, the task error names `task.gremlin_timeout` and
the configured limit.

Check where the graph configuration comes from, including on HStore.

- For a **file-backed graph**, set `task.gremlin_timeout=600` in its active
  properties file (normally `conf/graphs/<graph>.properties`).
- For a **PD-managed graph**, an explicit value in PD takes precedence. To
  set it at creation, include `"task.gremlin_timeout": 600` in the JSON for
  `POST /graphspaces/{space}/graphs/{graph}`. The graph update API cannot
  change this option in place.
- For **new or existing PD graphs without that key**, set
  `task.gremlin_timeout=600` in `conf/rest-server.properties`. This Server
  fallback stays out of PD. If omitted, the default is 300 seconds.

Use the same configuration on every Server that runs the graph's jobs and
restart all replicas after a change. The Docker entrypoint maps
`HG_SERVER_TASK_GREMLIN_TIMEOUT` to the Server fallback. See
[Helm job timeout settings](../../helm/hugegraph/docs/operations.md#gremlin-job-timeouts)
for both the file-backed default graph and PD-managed graphs.

The worker checks the deadline cooperatively and again before committing.
Timeout or cancellation observed before commit rolls back the open graph
transaction. A blocking backend call can outlast the budget. The deadline
cannot undo a commit already in progress or bound subsequent task result storage.

Let the job commit on success and roll back on failure. Use
`gremlinJob.updateProgress()` to report progress. The query policy supports
`path()` and `tree()` results, including trees with vertex and edge keys.

## Protocol and extension boundaries

In `policy` mode, Server accepts the existing GraphBinary V1, untyped GraphSON
V1/V2/V3 and typed GraphSON V2/V3 serializers. The approved registries are
`HugeGraphIoRegistry` and `HugeGraphSONV1MessageIoRegistry`; GraphBinary may use
HugeGraph's shipped registry builder or TinkerPop's standard builder. Custom
serializer classes, registry classes, builders and nonempty `custom` type codec
lists fail startup with `SCRIPT_SERIALIZER_CONFIG_DENIED`, before codec loading.
The framework's default serializers remain supported. Plugins that add wire types
require an explicit policy review and code change.

When authentication is configured, registered graphs and traversal-source origins
use `HugeGraphAuthProxy` and its traversal-source implementation, retaining both
data permissions and the Gremlin EXECUTE check. Server wraps configured HugeGraph
instances before registering traversal sources, and applies the same rule to
graph creation events. Request aliases, retained Session bindings and the final
Cypher graph selection are checked again, including Cypher's default-graph path.
No-auth deployments can continue to use raw graphs.

[Migrate callers](#migrate-callers) lists the required permissions and aliases.
Gremlin EXECUTE alone does not grant WRITE or DELETE.

REST GET and POST to `/gremlin` apply the same request policy through the
[embedded route](../gremlin-rest-execution.md) and HTTP forwarding. With
forwarding, verify the mode and authentication on the target listener as well.

Keep listeners on trusted networks, limit process credentials and apply
container memory and concurrency limits. Verify allowed reads and denied
writes with a read-only account before switching traffic.

Cypher parameters such as `$g`, `$graph` and `$schema` are data for the translator.
They retain the client data checks and do not replace Gremlin graph bindings.
Cypher retains its trusted translator and native predicates. Policy mode uses an
empty procedure context instead of the global plugin registry, so plugin `CALL`
procedures are unavailable. Translated results enter the same deadline and result
checks as Gremlin. The native-client Bytecode policy remains separate because it
rejects predicates that the trusted Cypher translator legitimately constructs.

Results accept supported data containers, fixed HugeGraph/TinkerPop element and
Path implementations, IDs, Date/OffsetDateTime/Blob values and traversal diagnostics.
Results include the known HugeGraph off-heap property implementations.
Returned `profile()` traversals keep their step order and are checked as consumed.
Nested values, Path labels, element properties, edge endpoint identities and metric
annotations remain checked; unsupported result implementations fail with
`SCRIPT_RESULT_DENIED` before serialization.
Bytecode containers are checked before iteration, retaining supported JDK
containers and TinkerPop Tree/BulkSet values. HTTP hands its validated request
object to the standard endpoint without decoding the client payload a second time.

Authentication revocation and authorization refresh for an existing WebSocket
connection require separate authentication lifecycle support. Script policies do
not add token revocation or refresh a Session owner's role after a role change.

## Compatibility with existing clients

Follow the [Session alias rules](#migrate-callers) on every request.
Initialize a new Session variable at the top level before assigning to it
inside a closure.

Session bindings are initialized for names used outside local declarations.
Adding a binding with the same name as a block local, loop variable or closure
parameter leaves that local scope and the external value independent, even
when the script also reads or updates the binding outside that scope.

For REST edge-label append and eliminate requests in both modes, the stored
type is authoritative. Older Java clients send `edgelabel_type: NORMAL` on
partial updates. This default and an omitted type both preserve the stored
type. Other explicit types must match the stored label. Creation is unchanged.

## Shared runtime

The shared runtime is packaged in the existing `hugegraph-struct` artifact. Java package names remain
`org.apache.hugegraph.security.script`.

```text
Server core ─┐
             ├─> Struct (types + script policies) ─> Commons
Store core ──┘
```

Struct declares `gremlin-groovy` as an optional dependency. Server core and Store
core explicitly supply it through their existing dependencies; other Struct
consumers do not inherit the Groovy runtime.

Store does not depend on Server core. The shared runtime resolves the fixed
Server graph and SchemaManager types only when those classes are present on the
deployment classpath. Store filters run without them. Server bindings keep the
existing concrete-type and class-loader checks; client scripts cannot select
additional host types.

The method manifests use the current `org.apache.hugegraph.struct.schema`
builder interfaces. Server and Store use the same Groovy policy implementation
and approved method manifests. QUERY and SCHEMA share the same method set,
while retaining separate binding permissions. The shared signatures live in
`common-methods.txt`; `query-methods.txt` and `store_filter-methods.txt` contain
profile additions, and `session-methods.txt` contains the session additions.
Public runtime constructors verify the union against the resolved dependencies.
An unreviewed new overload still prevents policy initialization.

## Local data operations and budgets

The compiler routes concatenation, repetition, padding, formatting, powers and selected decimal
operations through bounded helpers. Repetition output, initial collection capacity,
one-dimensional array length and range cardinality are capped at 65,536 units.
Power checks estimate integer bit growth; decimal checks bound precision and
absolute scale. Formatting delegates conversions to Java Formatter after checking
width and precision, and bounds the destination as text is appended.
Existing stored values can be formatted with bounded output; custom formatter callbacks are rejected.

Ordinary small calls retain their result types. Receiver bridges preserve safe
navigation and spread evaluation, including null elements and argument side
effects. Range creation and slicing retain Groovy's range implementations. Custom
collection load factors and dynamic multidimensional array allocation are rejected.

Concatenation checks the estimated output size before copying text, arrays or
collections. The bridge retains Groovy's selected overload, including null string
receivers, single-element Object arguments and primitive-array conversion.
For `Collection` and object-array variables, `+=` appends an `Object` argument
as one item even when it holds a collection. An `Iterable` argument adds its
elements individually.

Typed integer powers check magnitude growth before Groovy can allocate a
BigInteger. The generic Number power path retains its floating-point conversion
behavior.
Text preflight counts repeated aliases on each rendered occurrence and limits
visitation before native formatting. Groovy owns compound-assignment lvalue
memoization, including receiver and subscript evaluation.

String `concat`, literal `replace` and collection `addAll` also check size before
copying or modifying the receiver. Bulk insertion bounds the receiver size plus
the input collection size. Regex replacement preflights capture-group expansion
and unmatched text before calling JDK append operations, retaining numeric and
named group references, escaping, and zero-width matches.
Implicit GString conversions happen at their original evaluation positions.
Groovy renders interpolation through a bounded writer; lazy values are evaluated
once per occurrence, and nested collection/map text is checked as the native
formatter consumes it. This rendering uses the local text budget rather than
the client-binding size quota.

The execution deadline is cooperative: checks cover script loops, closures,
bounded helper iterations and result consumption. Regex operations invoked
during script evaluation share the evaluation deadline. These checks cannot forcibly
interrupt every JDK or third-party call, and the individual operation limits do
not cap the total heap retained by a request or multiple concurrent requests.
Policy mode still requires deployment resource controls and isolation validation.

## Pure Gremlin fast path

Non-session QUERY string evaluation can use TinkerPop's Gremlin language parser
without compiling Groovy. It accepts a complete, single traversal rooted at `g`,
with nested traversals, supported parameters and optional zero-argument
`next`, `hasNext`, `tryNext`, `toList`, `toSet`, `toBulkSet` or `iterate`.

```text
Complete string + validated request bindings
    ├─ Supported Gremlin syntax → parse tree → fresh traversal from current authorized g
    │                                         → validate its Bytecode → execute → guarded results
    └─ Other supported scripts → existing Groovy compiler and policy checks
```

The bounded parse cache stores syntax only. Each request resolves its own
parameters and graph, creates a new traversal and retains the existing binding,
authorization, execution-budget and result checks. TinkerPop's root visitor builds
the traversal once, without calling its terminal or applying strategies. Its
existing Bytecode is validated before iteration; no intermediate traversal,
Bytecode copy or JavaTranslator pass is needed. Server-configured source state
and authorization proxies are preserved. Only the trusted source's existing
source instructions are excluded from query validation; all instructions from
native client Bytecode remain checked.

Native Bytecode accepts TinkerPop's exact reference/detached vertex, edge,
vertex-property and property classes. Their IDs, labels, property keys and values,
meta-properties and edge endpoints retain data, depth and node-budget checks.
Arbitrary element subclasses are rejected before invoking their accessors.
This does not make graph elements valid ordinary client bindings or source state.

Once execution starts, failures propagate without retrying through Groovy.
Queries exceeding the Bytecode structural budget discard the unexecuted traversal
and fall back before iteration or graph mutation, retaining the existing Groovy
limits. Source suppliers and strategies are not executed by this preflight.
The parser consumes the entire input; a `g.` prefix alone never grants access.

Groovy closures, declarations, multiple statements, non-`g` aliases, session and
explicit `compile()` calls retain the Groovy path. Language-sensitive literals
such as decimals, interpolation, ranges, escaped strings and conflicting
parameter names also use Groovy, preserving its types and name resolution.
Null parameters/literals, array bindings and GString bindings use Groovy to
preserve overload selection, argument shape and string conversion.
Unsupported parameter positions in the upstream grammar fall back to Groovy.
`withSack` and `withSideEffect` keep their existing Groovy path because they can
carry richer source state than the Bytecode data policy permits.
SCHEMA and STORE_FILTER do not use this fast path. Legacy mode is unchanged.

The grammar route uses Gremlin language syntax and TinkerPop's typed builders;
explicit `compile()` checks Groovy syntax and types using the current engine
and global bindings before returning the compiled script. Some
Gremlin expressions accepted by `eval()` can therefore still be rejected when
explicitly compiled.

Engine metrics include `gremlinExecutions`, `gremlinParseHits`,
`gremlinParseMisses` and `gremlinParseEntries`; `compilations` continues to count
Groovy compilation. These counters describe routing, not latency or throughput.
The manual `ScriptPolicyBenchmark` includes a pure-query workload and a compiled
Groovy comparison; measure each mode in a separate JVM with representative data
before drawing deployment performance conclusions.

## Reviewing method manifest changes

Use Java 17 and run from the repository root:

```bash
python3 install-dist/scripts/script-policy/manifest_tool.py check
python3 -m unittest discover -s install-dist/scripts/script-policy -p 'test_*.py'
```

The tool packages the Core reactor and generates candidates under
`target/script-policy-candidates/`. It reports additions/removals for each
effective profile, grouping overloads by declaring type and method in
`changes.txt`, with exact signatures in `changes.json`. `check` exits with status
1 on policy drift, 2 on tool/build failure. `generate` writes the same candidates
and reports without treating drift as a command failure. Neither command changes
the checked-in approval files or disables runtime verification.

After a dependency upgrade, review both the declarative rules in
`ScriptMethodPolicy` and the generated changes, exercise affected compatibility
and denial tests, then explicitly copy approved candidate manifests into
`hugegraph-struct/src/main/resources/org/apache/hugegraph/security/script/`.
Sharing signatures between files does not count as an effective policy change.
The optional `--classpath-file` reuses a resolved Core runtime classpath and
requires a current reactor build; omit it for the normal build-and-check flow.

## Store scan lifecycle

Store filters decode the same schema-based persisted rows as ordinary scans.
They can test for the presence of an unsupported persisted property. Direct
value access is denied, and `properties()` includes only values the policy can
safely expose. Filters using other properties can still process the row.

Closing a scan request stream signals a half-close. The server can still deliver
results within the response credit already granted. Cancel the RPC to stop an
active filter. A filter failure terminates the response. The iterator releases
its delegate once and attaches a cleanup failure to the original error even
when the observer also closes the scan.

## Validation

The weekly workflow selects Memory, RocksDB and HStore for the full TinkerPop
Structure and Process suites in both modes. On `release-`, `test-` and
`tinkerpop-` validation branches, the same suites run in the backend jobs
selected by CI preflight. HStore remains subject to its job-selection input.
The HStore matrix applies the selected mode to both the Store service and the
TinkerPop test JVM.

The Server core tests use the matrix mode for scheduled Gremlin jobs.
The authenticated API compatibility suite, including its Raft variant, uses
`legacy` for administrative setup and cleanup scripts. Separate RocksDB startup
tests use the default policy with standard authentication on both the Gremlin
listener and REST endpoint. They check aliased reads and writes, a Session
commit, HTTP 403 for an account without execution permission and an authorized
REST job through completion, including its seeded result. The RocksDB policy
lane requires a passing report for both embedded and forwarded REST routes.

Build the complete reactor with Java 17, then select the relevant policy tests:

```bash
mvn clean compile -Dmaven.javadoc.skip=true
mvn test -pl hugegraph-server/hugegraph-test -am -P unit-test,memory \
  -Dtest=GremlinQueryFastPathTest,PolicyScriptEngineTest,PolicyCompatibilityTest,PolicySessionEngineTest,PolicyGraphModeTest,PolicyServerModeTest
mvn test -pl hugegraph-store/hg-store-node,hugegraph-store/hg-store-test -am \
  -P store-core-test -Dtest=ScanPolicyFailureTest,StorePolicyModeTest,GraphPartitionScanLifecycleTest
```

These checks do not establish production authentication, concurrent-load
performance, or policy deployment isolation qualification.
