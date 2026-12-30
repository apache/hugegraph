# REST paths and Gremlin requests

The REST listener uses paths such as `/versions`, `/graphspaces` and `/gremlin`.
`GET /apis` lists resource paths and methods. Each `url` starts with `/`
and includes the application path configured in `restserver.url`: a root
installation lists `/gremlin`, while `http://localhost:8080/hg` lists
`/hg/gremlin`. Call the listed path on the Server origin, without prepending
`/apis`. A gateway's additional external prefix may still need to be retained.

## Select a graph for synchronous Gremlin

GraphSpace names and graph names are case-sensitive. In a GraphSpace-enabled
Server, the graph binding is `<graphspace>-<graph>`, and its traversal-source
binding is `__g_<graphspace>-<graph>`. There is no implicit global `g`: a Server
can host multiple graphs. Supply aliases for the names used by the query:

```bash
curl -X POST 'http://localhost:8080/gremlin' \
  -H 'Content-Type: application/json' \
  -d '{"gremlin":"g.V().count()","aliases":{"graph":"DEFAULT-hugegraph","g":"__g_DEFAULT-hugegraph"}}'
```

For an authenticated Server, also supply its configured HTTP authentication
credentials, for example `curl -u "$HG_USER:$HG_PASSWORD"`. Request `bindings`
are query variables; they do not create graph bindings. An alias target must be
an existing graph or traversal-source binding, rather than a Gremlin expression
such as `graph.traversal()`.

Server 1.8 uses these GraphSpace-scoped bindings in standalone RocksDB mode too:
the default graph is `DEFAULT-hugegraph`, and its traversal source is
`__g_DEFAULT-hugegraph`. Disabling PD does not select legacy aliases. Only older
Servers without GraphSpace bindings use `<graph>` and `__g_<graph>`. Select the
Java client's GraphSpace to match the Server, and verify the configured names
before treating a `Could not rebind` response as a graph-registration failure.

## Export a shard with bounded pages

Both `GET .../traversers/vertices/scan` and `GET .../traversers/edges/scan`
require `start` and `end`. Missing either parameter returns HTTP 400 with its
name on every backend. This also changes HStore and in-memory requests that
previously interpreted missing bounds as zero; callers must now supply both.
See the [upgrade notes](upgrade-notes.md#required-shard-scan-bounds).

Empty strings represent open bounds in RocksDB and HBase. They do **not**
represent a whole-graph range in HStore or the in-memory backend. The following
example is for **RocksDB**:

```bash
curl -G 'http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/traversers/vertices/scan' \
  --data-urlencode 'start=' --data-urlencode 'end=' \
  --data-urlencode 'page=' --data-urlencode 'page_limit=1000'
```

Pass `page=` explicitly for the first page, then URL-encode the returned `page`
token on subsequent requests, keeping the same bounds. Stop when the returned
token is null or empty. Edge scans use the same pagination contract.

For HStore exports, first request the corresponding
`.../vertices/shards?split_size=1048576` or `.../edges/shards?split_size=1048576`.
Iterate **every** returned shard, using its exact `start` and `end` and a fresh
`page=` for each shard. Preserve the backend's boundary encoding, and do not
reuse vertex bounds for edges. An empty HStore range can stop after the
partition containing hash zero. A terminal page token finishes only that shard,
not the entire graph.

The in-memory backend does **not** support continuation pages, and a final open
bound is not supported there. Do not page or concatenate generated shards for a
reliable in-memory export. For a small, quiescent in-memory graph, use normal
graph reads and independent reconciliation instead.

Omitting `page` retains the existing unpaged scan behavior: `page_limit` does
not bound that response and the result has no continuation token. On backends
that support continuation pages, exporters must pass the empty initial page to
avoid reading an entire shard at once.

## Work with schema templates

Schema templates are available in PD mode. Select the graph space explicitly when
working with its templates. Who can list, read and create them depends on the `auth`
setting of the space:

- `auth: true`: users with any role in the space, either on the whole space or on one
  of its graphs.
- `auth: false`, as in the built-in `DEFAULT` space: every authenticated user.

To update or delete a template, the user must also be its creator or a manager of the
space. Global administrators can do all of this in every space.

## Count vertices reached by a traversal

`POST /graphspaces/{graphspace}/graphs/{graph}/traversers/count` requires a
source vertex ID and a nonempty `steps` array of step objects. A null request
body or a missing, null, or empty `steps` array returns HTTP 400. A null step
also returns HTTP 400. The optional `dedup_size` accepts a nonnegative
integer or `-1` and defaults to 1,000,000. Use `0` to skip deduplication or `-1`
to deduplicate without a size limit. An explicit null `dedup_size` returns HTTP 400.

## Run long queries as tasks

Synchronous execution has a configured timeout (`evaluationTimeout` in
`gremlin-server.yaml`, 30000 milliseconds by default). Large label counts may
scan substantial data even when a whole-graph count is fast. Use an asynchronous
job when a query can exceed this limit:

```bash
curl -X POST 'http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/jobs/gremlin' \
  -H 'Content-Type: application/json' \
  -d '{"gremlin":"g.V().hasLabel(\"person\").count()"}'
```

The response contains `task_id`. Poll
`GET /graphspaces/DEFAULT/graphs/hugegraph/tasks/{task_id}` until the task reports
a terminal status, then inspect `task_result`. A running task has not completed
its count. Omit `aliases` from the request. The job binds `graph` and `g` for
the graph selected in its path. In policy mode the graph name is also an alias
when it is a valid script variable and does not conflict with a server binding.
Use the same authentication as for the other Server APIs.

In policy mode an asynchronous Gremlin job has a separate execution budget.
Set `task.gremlin_timeout` in the graph properties to **1–86400 seconds**
(default **300**). This leaves the synchronous policy limit at 30 seconds.
See [scheduled queries](security/groovy-script-policies.md#migrating-scheduled-queries)
for timeout and transaction behavior.

## Filter traversal sources by property

For traversal requests that accept `sources.properties`, such as
`POST /graphspaces/DEFAULT/graphs/hugegraph/traversers/customizedpaths`, use
`"sources": {"label": "person", "properties": {"age": "P.outside(18, 21)"}}`
to select people whose age is below 18 or above 21. Both bounds are excluded.
This example assumes a range index on the `age` property of `person` vertices.

## Create another graph

In PD mode, list graph spaces with `GET /graphspaces`. This listing is not
supported in standalone mode; skip it and use `GET /graphs` to list configured
graphs. Create a graph using
`POST /graphspaces/DEFAULT/graphs/{graph}` with the graph configuration expected
by the backend. `POST /graphs` is not the graph-creation contract. Creating a
graph requires the corresponding Server permissions and backend configuration.
