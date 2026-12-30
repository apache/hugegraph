# REST paths and Gremlin requests

The REST listener uses paths such as `/versions`, `/graphspaces` and `/gremlin`.
`GET /apis` lists resource paths and methods. Each `url` starts with `/`
and includes the application path configured in `restserver.url`: a root
installation lists `/gremlin`, while `http://localhost:8080/hg` lists
`/hg/gremlin`. Call the listed path on the Server origin, without prepending
`/apis`. A gateway's additional external prefix may still need to be retained.

## Add to a vertex property in parallel

On one Server, overlapping `PUT /graphspaces/{graphspace}/graphs/{graph}/graph/vertices/batch`
requests using `SUM` wait for each other on the same vertex IDs through commit or rollback.
This coordination is local to that endpoint and Server process. It does not cover other
write paths or requests sent to different Servers.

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

For a standalone legacy graph with no GraphSpace, use `<graph>` and
`__g_<graph>` instead. The Java client builds the appropriate aliases from its
configured GraphSpace and graph. Verify the configured names before treating a
`Could not rebind` response as a graph-registration failure.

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

## Update one vertex or edge in parallel

An update reads the whole vertex or edge, changes it and writes it back.
`PUT .../graph/vertices/{id}` and `PUT .../graph/edges/{id}` requests for the
same element run one after the other within one Server, from the read to the
commit. Updates of other elements do not wait for them.

- A waiting request keeps its worker thread. Fewer than half of
  `restserver.max_worker_threads` can wait for one element, for example 7 of 16.
  One more update of it returns HTTP 503 at once.
- The Server keeps one worker thread free to refuse requests. When all others are
  busy, it returns HTTP 503 for requests of other elements too. With 2 or 3 worker
  threads, the updates of one element can cause this. Two elements that many
  clients change can cause it with any number of threads, because the limit counts
  for each element. Refused requests that are sent again at once also use threads
  for a moment. Let fewer clients update such elements at the same time, or set
  `restserver.max_worker_threads` to at least the number of all these clients
  plus 2.
- When `restserver.request_timeout` ends the wait, the request returns HTTP 503.
  With `-1` the wait has no limit.
- HTTP 503 from the Server means that this update was not written. Send it again
  after a short pause, and wait longer each time. A lost connection, HTTP 500, or
  HTTP 400 with an exception of the storage, such as `BackendException` or
  `HugeException`, does not tell whether it was written, so read the element
  first.
- Many clients that change one element all the time limit each other. Collect
  the changes in the client and send them as one update, or spread them over
  several elements. More worker threads do not make these updates faster.
- All other writes (creates, batch updates, also those with `SUM`, deletes,
  Gremlin, Cypher and jobs) and requests to other Servers do not take part. Do
  not change an element through them at the same time.

## Create another graph

In PD mode, list graph spaces with `GET /graphspaces`. This listing is not
supported in standalone mode; skip it and use `GET /graphs` to list configured
graphs. Create a graph using
`POST /graphspaces/DEFAULT/graphs/{graph}` with the graph configuration expected
by the backend. `POST /graphs` is not the graph-creation contract. Creating a
graph requires the corresponding Server permissions and backend configuration.
