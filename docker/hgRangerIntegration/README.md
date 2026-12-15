# HugeGraph Ranger Plugin — Integration Test Guide

## Prerequisites

- Docker and Docker Compose installed
- Maven 3.5+ and Java 17
- HugeGraph source cloned, on branch `RangerPlugin`

---

## Step 1 — No manual build needed

`docker-compose.yml` builds the `hugegraph` image straight from source via
`Dockerfile.hugegraph`, which runs:

```bash
mvn package -pl hugegraph-server/hugegraph-dist -am -DskipTests -Dwith-ranger-plugin
```

`-Dwith-ranger-plugin` bundles the shaded `hugegraph-ranger-plugin-<version>-plugin.jar`
(the one with Ranger's runtime deps, not the ~44 KB thin jar) directly into the
distribution's `lib/`. There's nothing to build or mount by hand — `docker compose up`
(Step 2 below) does it all.

That one property gates the plugin in two places, both opt-in:

- `hugegraph-server/pom.xml` — declares `hugegraph-ranger-plugin` as a module, so
  without the flag it is not in the reactor and is never compiled. This is also what
  keeps Ranger's dependency tree out of
  `install-dist/scripts/dependency/known-dependencies.txt` and `release-docs/LICENSE`.
- `hugegraph-server/hugegraph-dist/pom.xml` — adds the shaded jar to the distribution.

So a plain `mvn package` omits the plugin entirely and standalone HugeGraph builds are
unaffected. The flip side: any command that selects the module with `-pl` **must** pass
the flag too, or Maven fails with `Could not find the selected project in the reactor`.

If you want to build the distribution standalone (outside Docker) — e.g. to inspect
`lib/` or run HugeGraph directly on the host — use the same command from the repo root:

```bash
mvn clean package -pl hugegraph-server/hugegraph-dist -am -DskipTests -Dwith-ranger-plugin
```

This produces `hugegraph-server/apache-hugegraph-server-<version>/` with the plugin already
in `lib/`.

---

## Step 2 — Docker Compose Stack

The `docker-compose.yml` defines the stack with 4 services:

**Services:**
- `ranger-db` — PostgreSQL 14 (Ranger Admin metadata store; not published to the host —
  use `docker compose -f docker/hgRangerIntegration/docker-compose.yml exec ranger-db psql -U postgres ranger`)
- `ranger-solr` — Solr 8.11 (audit backend for Ranger Admin)
- `ranger` — Apache Ranger 2.9.0 on Java 17 (policy server), built from `Dockerfile.ranger`
- `hugegraph` — HugeGraph built from this checkout (graph database with Ranger plugin)

**Key files:**
- `Dockerfile.hugegraph` — builds HugeGraph with Ranger plugin, audit directory
- `Dockerfile.ranger` — Ranger Admin on Java 17 with the thin plugin jar baked onto its classpath
- `ranger-hugegraph-security.xml` — plugin-side Ranger config
- `rest-server.properties` — HugeGraph REST server config
- `solr-init.sh` — creates the `ranger_audits` Solr core on startup

> **Both server configs must name the Ranger authenticator.** `rest-server.properties`
> (`auth.authenticator`) covers the REST API; `conf/gremlin-server.yaml` needs its own
> `authentication` block, which `Dockerfile.hugegraph` appends when building the image:
>
> ```yaml
> authentication: {
>   authenticator: org.apache.hugegraph.ranger.RangerHugeGraphAuthenticator,
>   authenticationHandler: org.apache.hugegraph.auth.WsAndHttpBasicAuthHandler,
>   config: {tokens: conf/rest-server.properties}
> }
> ```
>
> Without it the Gremlin server accepts unauthenticated requests and `POST /gremlin` runs
> as `admin`, which is exempt from Ranger enforcement: any logged-in user can read the
> whole graph through Gremlin even where the REST API denies them.

The Ranger Admin password is `rangerR0cks!`: the `apache/ranger:2.9.0` image uses
`RANGER_DB_PASSWORD` from `docker-compose.yml` for the `admin` login as well as the DB user.

> **Test stack only:** `Dockerfile.ranger` sets
> `ranger.admin.allow.unauthenticated.download.access=true`, so the HugeGraph plugin can
> download policies without Ranger credentials. Ranger 2.9 rejects that by default
> (`Unauthenticated access not allowed` in the HugeGraph log). Production deployments must
> authenticate the plugin to Ranger Admin (Kerberos or JWT) instead.

> **Test stack only:** the Ranger Admin (`rangerR0cks!`) and HugeGraph (`admin`) passwords
> are fixed in this directory, so `docker-compose.yml` publishes ports 6080 and 8080 on
> `127.0.0.1` only, like Solr's 8983. To reach the stack from another machine, use an SSH
> tunnel (`ssh -L 6080:localhost:6080 -L 8080:localhost:8080 <host>`). Production
> deployments must set their own admin passwords and network exposure.

---

## Step 3 — Start the Stack

```bash
# Start the full stack (builds the hugegraph and ranger images from source on first run)
docker compose -f docker/hgRangerIntegration/docker-compose.yml up -d
```

The Solr and Ranger Admin containers take ~30 s to initialise with cached images, and a few
minutes on the first build. Check status:

```bash
docker compose -f docker/hgRangerIntegration/docker-compose.yml ps
# ranger-db    - healthy
# ranger-solr  - healthy (Solr core created, audit backend ready)
# ranger       - healthy (Ranger Admin with Solr audit enabled)
# hugegraph    - healthy (with Ranger plugin)
```

**What happens during startup:**
1. PostgreSQL starts and initializes the Ranger Admin database
2. Solr starts and `solr-init.sh` creates the `ranger_audits` core
3. Ranger Admin starts and configures Solr as the audit backend
4. HugeGraph starts and loads the Ranger plugin

Until Step 4b creates the `hugegraph` service in Ranger Admin, the plugin's policy poll
logs `Error getting policies; service not found` (HTTP 404) and `cache file does not
exist` every 30 seconds. This is expected on a fresh stack and stops on the first poll
after Step 4b.

If any container fails, check logs with `docker compose logs <service>`.

---

> **Automated run:** once all four containers are healthy,
> `docker/hgRangerIntegration/scripts/e2e-verify.sh` runs Steps 4–9 below and prints a
> PASS/FAIL line per check. It also verifies that `GET /graphspaces/DEFAULT/graphs` hides
> graphs Ranger denies. It is safe to re-run, and Step 8 stops and restarts `ranger`.

## Step 4 — Register the HugeGraph Service in Ranger Admin

These steps are one-time setup. Run them after Ranger Admin is healthy.

**Ranger Admin credentials: `admin` / `rangerR0cks!`**

### 4a. Register the service definition

```bash
curl -s -u 'admin:rangerR0cks!' \
  -X POST http://localhost:6080/service/plugins/definitions \
  -H "Content-Type: application/json" \
  -d @hugegraph-server/hugegraph-ranger-plugin/src/main/resources/ranger-servicedef-hugegraph.json
```

Expected: HTTP 200 with a JSON body containing `"name": "hugegraph"`.

If you see `service def with the name[hugegraph] already exists` the definition is already registered — continue with 4b.

### 4b. Create a HugeGraph service instance

```bash
curl -s -u 'admin:rangerR0cks!' \
  -X POST http://localhost:6080/service/plugins/services \
  -H "Content-Type: application/json" \
  -d '{
    "name": "hugegraph",
    "displayName": "HugeGraph",
    "description": "Local HugeGraph test instance",
    "type": "hugegraph",
    "isEnabled": true,
    "configs": {
      "username": "admin",
      "password": "admin",
      "hugegraph.url": "http://hugegraph:8080"
    }
  }'
```

Expected: HTTP 200 with a JSON body containing `"id"`. Confirm:
```bash
curl -s -u 'admin:rangerR0cks!' \
  http://localhost:6080/service/plugins/services/name/hugegraph | python3 -m json.tool | grep '"id"'
```

### 4c. Verify Ranger Admin can load the plugin class

Nothing to deploy. `Dockerfile.ranger` bakes the thin `hugegraph-ranger-plugin` jar into
the Ranger image under
`ews/webapp/WEB-INF/classes/ranger-plugins/hugegraph/`, which is where Ranger Admin
looks for a service definition's `implClass`. That class, `RangerHugeGraphService`,
backs both the **Test Connection** button and the policy editor's **resource
autocomplete** (Graph Space -> Graph -> Resource Type -> Label). Both log in to HugeGraph
with the service's `username`/`password`; **Test Connection** lists the graphs of the
`DEFAULT` graphspace and fails if HugeGraph rejects those credentials (HTTP 401/403).

Confirm it with the exact call the autocomplete makes. `lookupResource/hugegraph` takes
the service *instance* name from step 4b, so run that step first:

```bash
curl -s -u 'admin:rangerR0cks!' \
  -X POST http://localhost:6080/service/plugins/services/lookupResource/hugegraph \
  -H "Content-Type: application/json" \
  -d '{"userInput":"","resourceName":"graph","resources":{"graphspace":["DEFAULT"]}}'
```

Expected: `["hugegraph"]`.

If it returns `"service" is null`, the `hugegraph` service instance does not exist yet —
run step 4b.

If it returns `[]`:

```bash
# is the jar in the image?
docker exec ranger ls \
  /opt/ranger/admin/ews/webapp/WEB-INF/classes/ranger-plugins/hugegraph/

# did the class fail to load?
docker logs ranger 2>&1 | grep -iE "hugegraph|ClassNotFound"

# is implClass still set on the service definition?
curl -s -u 'admin:rangerR0cks!' \
  http://localhost:6080/service/plugins/definitions/name/hugegraph \
  | grep -o '"implClass":"[^"]*"'
```

A stack created before the jar was baked in still runs the stock image — rebuild it:

```bash
docker compose -f docker/hgRangerIntegration/docker-compose.yml up -d --build ranger
```

Resource fields are plain text inputs, so an empty autocomplete never blocks policy
creation: you can always type `DEFAULT`, `hugegraph`, `vertex` and so on by hand.

---

## Step 5 — Create Test Users in HugeGraph

```bash
# Create user "bob" with password "bobpass"
curl -u admin:admin \
-X POST http://localhost:8080/graphspaces/DEFAULT/auth/users \
-H "Content-Type: application/json" \
-d '{"user_name": "bob", "user_password": "bobpass"}'

# Create user "alice" with password "alicepass"
curl -u admin:admin \
-X POST http://localhost:8080/graphspaces/DEFAULT/auth/users \
-H "Content-Type: application/json" \
-d '{"user_name": "alice", "user_password": "alicepass"}'
```

---

## Step 6 — Create Ranger Policies

Ranger only accepts policies for users it knows about. Without this, the policy below
is rejected with `User name: bob specified in policy does not exist in ranger admin`,
and every login by `bob` or `alice` then fails with `Authentication failed` because
Ranger grants them nothing. Register both users in Ranger Admin first:

```bash
for u in bob alice; do
  curl -s -u 'admin:rangerR0cks!' \
    -X POST http://localhost:6080/service/xusers/secure/users \
    -H "Content-Type: application/json" \
    -d "{\"name\": \"$u\", \"firstName\": \"$u\", \"password\": \"${u}Ranger1\",
         \"userRoleList\": [\"ROLE_USER\"], \"status\": 1}" | grep -o '"name":"[^"]*"'
done
```

Expected: `"name":"bob"` and `"name":"alice"`. These Ranger-side passwords only satisfy
Ranger's password rules and are never used; HugeGraph still checks `bobpass` and
`alicepass` from Step 5.

> **Important:** Ranger rejects two separate policies with overlapping resource patterns
> (`graphspace/*`, `graph/*`, etc. match the same space). Bob, Alice, and HugeGraph's
> `admin` user must all be in a **single combined policy** with separate `policyItems`
> entries.

> **Why `resource-type: ["*"]`?** `"*"` is used in this example so that the policy covers
> every resource type. A scoped policy (for example `resource-type: ["vertex"]` or
> `label: ["person"]`) is also admitted at login, because the login check asks whether any
> policy grants the action on any resource, and the graph stays visible in the graph
> listing and graph get. Ranger then decides each request on its real type and label.
> Reading elements also requires READ on the label's schema type, so `["vertex"]` alone is
> not enough: use `["vertex", "vertex_label"]` for vertices (`edge_label` for edges, and
> `property_key` may also be needed for labels that have properties). With a label-scoped
> policy (for example `label: ["person"]`), the unfiltered vertex list fails with `400`
> when other vertex labels exist; query by label (`?label=person`) or by id instead.

> **Why include `admin`?** `HugeGraphAuthProxy` still calls into the Ranger authorizer
> for the `admin` role so that admin's actions land in Ranger's audit log — but it
> discards the verdict, so admin is never actually denied regardless of policy. Without
> a matching policy, admin's actions are audited as `Result: Denied` (harmless, but
> confusing to read). Add `admin` to this policy so Ranger's own verdict is `Allowed`
> and the audit trail reflects that admin genuinely has access, not just that it was
> let through unconditionally.

```bash
curl -s -u 'admin:rangerR0cks!' \
  -X POST http://localhost:6080/service/plugins/policies \
  -H "Content-Type: application/json" \
  -d '{
    "name": "hugegraph-access",
    "service": "hugegraph",
    "isEnabled": true,
    "isAuditEnabled": true,
    "resources": {
      "graphspace":     {"values": ["*"], "isExcludes": false, "isRecursive": false},
      "graph":          {"values": ["*"], "isExcludes": false, "isRecursive": false},
      "resource-type":  {"values": ["*"], "isExcludes": false, "isRecursive": false},
      "label":          {"values": ["*"], "isExcludes": false, "isRecursive": false}
    },
    "policyItems": [
      {
        "users":      ["bob"],
        "groups":     [],
        "accesses":   [{"type": "read", "isAllowed": true}],
        "conditions": [],
        "delegateAdmin": false
      },
      {
        "users":      ["alice"],
        "groups":     [],
        "accesses":   [{"type": "admin", "isAllowed": true}],
        "conditions": [],
        "delegateAdmin": false
      },
      {
        "users":      ["admin"],
        "groups":     [],
        "accesses":   [
          {"type": "read", "isAllowed": true},
          {"type": "write", "isAllowed": true},
          {"type": "delete", "isAllowed": true},
          {"type": "execute", "isAllowed": true},
          {"type": "admin", "isAllowed": true}
        ],
        "conditions": [],
        "delegateAdmin": false
      }
    ]
  }'
```

Expected: HTTP 200 with `"id"` in the response.

Wait ~30 seconds for HugeGraph to pull the new policies from Ranger Admin.

Confirm admin's actions are now audited as allowed, not just let through:

```bash
curl -s -o /dev/null -w "%{http_code}\n" -u admin:admin \
  http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/schema/propertykeys
# Expected: 200

curl -s -u 'admin:rangerR0cks!' \
  "http://localhost:6080/service/assets/accessAudit?requestUser=admin&sortBy=eventTime&descending=true&pageSize=5" \
  | python3 -m json.tool | grep -E '"eventTime"|"accessResult"'
# Expected: accessResult 1 (Allowed) for the most recent entries
```

Audit events can take up to ~1 minute to reach Ranger Admin (Solr delivery is slow), so the
query may come back empty at first. Re-run it until it returns entries.

---

## Step 7 — Run the Smoke Tests

All tests use the REST API (`/graphspaces/DEFAULT/graphs/hugegraph/...`) rather than the
Gremlin endpoint, which has serialization issues in this deployment.

### Setup — create schema and real graph data

The read tests below (Test 1, Test 3) only exercise the per-request Ranger check
(`checkResourceAuthorizer`) if there is actual data to iterate — an empty result set never
reaches the authorizer for a real element. Create schema and a couple of elements as
**alice** (admin) before running the read tests, using fixed (`CUSTOMIZE_STRING`) vertex
IDs so later tests can address them directly.

```bash
# Vertex labels — CUSTOMIZE_STRING lets us assign ids explicitly below
curl -s -o /dev/null -w "%{http_code}\n" -u alice:alicepass \
  -X POST http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/schema/vertexlabels \
  -H "Content-Type: application/json" \
  -d '{"name":"person","id_strategy":"CUSTOMIZE_STRING"}'
# Expected: 201

curl -s -o /dev/null -w "%{http_code}\n" -u alice:alicepass \
  -X POST http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/schema/vertexlabels \
  -H "Content-Type: application/json" \
  -d '{"name":"software","id_strategy":"CUSTOMIZE_STRING"}'
# Expected: 201

# Edge label "likes" from person -> software
curl -s -o /dev/null -w "%{http_code}\n" -u alice:alicepass \
  -X POST http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/schema/edgelabels \
  -H "Content-Type: application/json" \
  -d '{"name":"likes","source_label":"person","target_label":"software"}'
# Expected: 201

# Vertices with fixed ids "p1" (person) and "s1" (software)
curl -s -o /dev/null -w "%{http_code}\n" -u alice:alicepass \
  -X POST http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/graph/vertices \
  -H "Content-Type: application/json" \
  -d '{"label":"person","id":"p1","properties":{}}'
# Expected: 201

curl -s -o /dev/null -w "%{http_code}\n" -u alice:alicepass \
  -X POST http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/graph/vertices \
  -H "Content-Type: application/json" \
  -d '{"label":"software","id":"s1","properties":{}}'
# Expected: 201

# Edge "p1 -likes-> s1"
curl -s -o /dev/null -w "%{http_code}\n" -u alice:alicepass \
  -X POST http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/graph/edges \
  -H "Content-Type: application/json" \
  -d '{"label":"likes","outV":"p1","outVLabel":"person","inV":"s1","inVLabel":"software","properties":{}}'
# Expected: 201
```

### Test 1 — Bob can read vertices ✅

```bash
curl -s --compressed -u bob:bobpass \
  http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/graph/vertices
```

Expected: a `vertices` array containing `p1` (label `person`) and `s1` (label `software`).
Because these are now real elements, the underlying `FilterIterator` in
`HugeGraphAuthProxy.verifyElemPermission` calls `checkResourceAuthorizer()` per element,
consulting Ranger with the real `graphspace/graph/resource-type/label` — see the audit
verification at the end of this step.

### Test 2 — Bob cannot create a schema ❌

```bash
curl -s -o /dev/null -w "%{http_code}\n" -u bob:bobpass \
  -X POST http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/schema/vertexlabels \
  -H "Content-Type: application/json" \
  -d '{"name":"nope","id_strategy":"DEFAULT"}'
```

Expected: `403`

This does **not** exercise the Ranger per-request check — it demonstrates the local
`RolePerm.match()` gate. Bob's HugeGraph role only grants `READ`, so
`HugeGraphAuthProxy.verifyResPermission()` (`HugeGraphAuthProxy.java:1197`) rejects the
`WRITE` attempt before `matched` is ever `true`, and the code at
`HugeGraphAuthProxy.java:1213-1216` (`if (matched && RESOURCE_AUTHORIZER != null && ...)`)
short-circuits — Ranger is never consulted at all for this call. Confirm this by checking
the audit log after this request: there should be **no** new entry for it, since
`RangerHugeGraphPlugin.isAllowed()` was never invoked.

### Test 3 — Bob can also read edges ✅

Bob's policy covers `resource-type: ["*"]` which includes edges, so this succeeds either
way. Because the `likes` edge created in Setup is a real element, this request is also
checked against Ranger with the *real* resource-type/label being accessed (`edge`/`likes`
here) — see Test 3b below for a case that actually depends on the real label, since this
test would pass either way.

```bash
curl -s -o /dev/null -w "%{http_code}\n" -u bob:bobpass \
  http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/graph/edges
```

Expected: `200`, with the `likes` edge from `p1` to `s1` in the `edges` array.

### Test 3b — Fine-grained per-label denial ❌ (regression test for real enforcement)

Keep bob's wildcard `label: ["*"]` read grant in place. Ranger policies are
additive/allow-list: a policy that grants read on `label: ["person"]` only adds a grant, it
never implies "deny read on every other label." Narrowing bob's allow grant to `person`
would split by-id and `?label=` reads into person (allowed) and software (denied), but the
unfiltered `/graph/vertices` list would return `400` ("Failed to serialize vertices")
because the `software` vertex label is denied. This test instead keeps the wildcard allow
and adds a second, higher-priority policy with an explicit **`denyPolicyItems`** entry scoped to
`label: ["software"]`, to demonstrate deny-over-allow on the real label. Ranger evaluates
deny policies with priority over allow policies for a matching resource, so the per-element
check on the real label denies `software` specifically while `person` still matches only
the allow.

```bash
# 1. Get the combined policy id (created in Step 6)
POLICY_ID=$(curl -s -u 'admin:rangerR0cks!' \
  "http://localhost:6080/service/plugins/policies?serviceName=hugegraph&policyName=hugegraph-access" \
  | python3 -m json.tool | grep '"id"' | head -1 | grep -o '[0-9]*')
echo "Policy id: $POLICY_ID"

# 2. Add a deny policy for bob's read on label "software" only. Bob's wildcard read
#    grant in hugegraph-access (id=$POLICY_ID) is left untouched — this is additive.
curl -s -u 'admin:rangerR0cks!' \
  -X POST http://localhost:6080/service/plugins/policies \
  -H "Content-Type: application/json" \
  -d '{
    "name": "hugegraph-bob-deny-software",
    "service": "hugegraph",
    "isEnabled": true,
    "isAuditEnabled": true,
    "policyPriority": 1,
    "resources": {
      "graphspace":    {"values": ["*"], "isExcludes": false, "isRecursive": false},
      "graph":         {"values": ["*"], "isExcludes": false, "isRecursive": false},
      "resource-type": {"values": ["*"], "isExcludes": false, "isRecursive": false},
      "label":         {"values": ["software"], "isExcludes": false, "isRecursive": false}
    },
    "policyItems": [
      {
        "users":      ["admin"],
        "groups":     [],
        "accesses":   [
          {"type": "read", "isAllowed": true},
          {"type": "write", "isAllowed": true},
          {"type": "delete", "isAllowed": true},
          {"type": "execute", "isAllowed": true},
          {"type": "admin", "isAllowed": true}
        ],
        "conditions": [],
        "delegateAdmin": false
      }
    ],
    "denyPolicyItems": [
      {
        "users":      ["bob"],
        "groups":     [],
        "accesses":   [{"type": "read", "isAllowed": true}],
        "conditions": [],
        "delegateAdmin": false
      }
    ]
  }'
# Expected: 200 with "id" in the response

# 3. Wait for policy refresh (default poll interval: 30s)
sleep 35

# 4. Bob reading vertex "p1" (label "person") — still allowed. Note the vertex id must be
#    URL-encoded (%22p1%22) — a literal quote in the path 500s with a URISyntaxException
#    rather than exercising the permission check at all.
curl -s -o /dev/null -w "%{http_code}\n" -u bob:bobpass \
  http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/graph/vertices/%22p1%22
# Expected: 200

# 5. Bob reading vertex "s1" (label "software") — now denied
curl -s -o /dev/null -w "%{http_code}\n" -u bob:bobpass \
  http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/graph/vertices/%22s1%22
# Expected: 403
```

Confirm the denial reached the real per-request check (not a local-role rejection, since
bob's base role still grants `READ` generally) by checking the audit log for a `result: 0`
entry with `resource` containing `.../vertex/software` and `reqUser: bob`:

The local audit file is flushed in batches, so the `result: 0` entry can appear a few
seconds after the 403. Wait ~10 s first (or re-run the command if the entry is missing):

```bash
docker exec hugegraph tail -n 20 /var/log/ranger/audit/hugegraph_ranger_audit.log
```

**Cleanup:** delete the `hugegraph-bob-deny-software` policy before continuing to Test 4,
so later steps that expect bob to read any label are not affected by this deny rule.

```bash
DENY_POLICY_ID=$(curl -s -u 'admin:rangerR0cks!' \
  "http://localhost:6080/service/plugins/policies?serviceName=hugegraph&policyName=hugegraph-bob-deny-software" \
  | python3 -m json.tool | grep '"id"' | head -1 | grep -o '[0-9]*')
curl -s -u 'admin:rangerR0cks!' -X DELETE \
  "http://localhost:6080/service/plugins/policies/$DENY_POLICY_ID" -o /dev/null -w "%{http_code}\n"
# Expected: 204
sleep 35
```

### Test 3c — Gremlin is enforced ❌/✅

Bob's Step 6 policy grants `read` but not `execute`, so he must not be able to run Gremlin.
This guards against the Gremlin server being left unauthenticated (see Step 2).

```bash
# Bob has no execute grant — denied
curl -s -w "\n%{http_code}\n" -u bob:bobpass \
  -X POST http://localhost:8080/gremlin \
  -H "Content-Type: application/json" \
  -d '{"gremlin":"g.V().limit(10)","bindings":{},"language":"gremlin-groovy","aliases":{"graph":"DEFAULT-hugegraph","g":"__g_DEFAULT-hugegraph"}}'
# Expected: 403, "Permission denied: execute ... type=GREMLIN"

# Alice (admin grant) — allowed, returns p1 and s1
curl -s -w "\n%{http_code}\n" -u alice:alicepass \
  -X POST http://localhost:8080/gremlin \
  -H "Content-Type: application/json" \
  -d '{"gremlin":"g.V().limit(10)","bindings":{},"language":"gremlin-groovy","aliases":{"graph":"DEFAULT-hugegraph","g":"__g_DEFAULT-hugegraph"}}'
# Expected: 200 with vertices p1 and s1
```

Confirm Gremlin ran as the real user, not `admin`:

```bash
docker exec hugegraph grep "execute" logs/audit-hugegraph-server.log | tail -n 5
# Expected: "User 'alice' is allowed to execute ..." (never User 'admin' for these requests)
```

### Test 4 — Alice can do everything ✅

```bash
# Create a new vertex label as alice — "person2", not "person" (that name was
# already taken by the Setup step above; reusing it 400s with ExistedException,
# a schema-validation error unrelated to Ranger)
curl -s -o /dev/null -w "%{http_code}\n" -u alice:alicepass \
  -X POST http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/schema/vertexlabels \
  -H "Content-Type: application/json" \
  -d '{"name":"person2","id_strategy":"DEFAULT"}'
```

Expected: `201`

```bash
# Alice can also read vertices
curl -s --compressed -u alice:alicepass \
  http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/graph/vertices
```

Expected: a `vertices` array containing `p1` and `s1` from the Setup step.

### Test 5 — Unknown user is rejected ❌

Use a protected endpoint — `/versions` is public and always returns 200.

```bash
curl -s -o /dev/null -w "%{http_code}\n" -u nobody:wrongpass \
  http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/graph/vertices
```

Expected: `401`

### Verify audit entries reflect the real request (do this after Tests 1-4)

After running the smoke tests above, check the audit log and confirm each entry's
`resource`/`access`/`action` fields (see [Audit logs](#audit-logs) below) match the operation
that was actually performed, not a generic placeholder:

```bash
docker exec hugegraph tail -n 20 /var/log/ranger/audit/hugegraph_ranger_audit.log
```

For example, after Test 1 (bob reading vertices), look for an entry with
`"reqUser":"bob"`, `"access":"read"`, `"action":"read"`, and `"resource"` containing
`hugegraph/vertex` (not the stale `*/*/all/*` / null-access-type values). Test 2's denial
(bob's schema create) does **not** produce a corresponding audit entry at all — as noted
in Test 2, that request never reaches `RangerHugeGraphPlugin.isAllowed()`. For a denial
that *does* reach Ranger, see Test 3b, which confirms a `"result":0` entry for the
per-label deny.

---

## Step 8 — Verify Policy Caching

Test that HugeGraph continues to serve Ranger policies even if Ranger Admin goes down (uses local cache).

```bash
# Stop Ranger Admin
docker compose -f docker/hgRangerIntegration/docker-compose.yml stop ranger

# Bob can still read vertices (served from local cache)
curl -s --compressed -u bob:bobpass \
  http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/graph/vertices
```

Because the per-request check now consults `RangerBasePlugin.isAccessAllowed()` directly
against the locally cached policy (not just the once-at-login role fetch), this also confirms
per-request enforcement itself keeps working while Ranger Admin is down — check the audit log
(`docker exec hugegraph tail -n 5 /var/log/ranger/audit/hugegraph_ranger_audit.log`) for a fresh entry
with real `resource`/`access` values even with Ranger Admin stopped.

```bash
# Bring Ranger Admin back
docker compose -f docker/hgRangerIntegration/docker-compose.yml start ranger
```

Wait until `ranger` is healthy again
(`docker compose -f docker/hgRangerIntegration/docker-compose.yml ps`) before continuing.

---

## Step 9 — Test Dynamic Policy Update

Verify that a policy change in Ranger Admin takes effect without restarting HugeGraph.

Because Ranger rejects overlapping resource patterns, all users share one policy
(`hugegraph-access`, created in Step 6). To add write access for bob, update that
policy via `PUT` rather than creating a new one. Its id differs between runs, so the
commands below look it up by name.

```bash
# 1. Confirm bob currently cannot write schema
curl -s -o /dev/null -w "%{http_code}\n" -u bob:bobpass \
  -X POST http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/schema/vertexlabels \
  -H "Content-Type: application/json" \
  -d '{"name":"testlabel","id_strategy":"DEFAULT"}'
# Expected: 403

# 2. Get the policy id
POLICY_ID=$(curl -s -u 'admin:rangerR0cks!' \
  "http://localhost:6080/service/plugins/policies?serviceName=hugegraph&policyName=hugegraph-access" \
  | python3 -m json.tool | grep '"id"' | head -1 | grep -o '[0-9]*')
echo "Policy id: $POLICY_ID"

# 3. Update the policy — add write access for bob alongside existing read
curl -s -u 'admin:rangerR0cks!' \
  -X PUT "http://localhost:6080/service/plugins/policies/$POLICY_ID" \
  -H "Content-Type: application/json" \
  -d "{
    \"id\": $POLICY_ID,
    \"name\": \"hugegraph-access\",
    \"service\": \"hugegraph\",
    \"isEnabled\": true,
    \"isAuditEnabled\": true,
    \"resources\": {
      \"graphspace\":    {\"values\": [\"*\"], \"isExcludes\": false, \"isRecursive\": false},
      \"graph\":         {\"values\": [\"*\"], \"isExcludes\": false, \"isRecursive\": false},
      \"resource-type\": {\"values\": [\"*\"], \"isExcludes\": false, \"isRecursive\": false},
      \"label\":         {\"values\": [\"*\"], \"isExcludes\": false, \"isRecursive\": false}
    },
    \"policyItems\": [
      {
        \"users\": [\"bob\"], \"groups\": [],
        \"accesses\": [{\"type\": \"read\", \"isAllowed\": true}, {\"type\": \"write\", \"isAllowed\": true}],
        \"conditions\": [], \"delegateAdmin\": false
      },
      {
        \"users\": [\"alice\"], \"groups\": [],
        \"accesses\": [{\"type\": \"admin\", \"isAllowed\": true}],
        \"conditions\": [], \"delegateAdmin\": false
      },
      {
        \"users\": [\"admin\"], \"groups\": [],
        \"accesses\": [
          {\"type\": \"read\", \"isAllowed\": true},
          {\"type\": \"write\", \"isAllowed\": true},
          {\"type\": \"delete\", \"isAllowed\": true},
          {\"type\": \"execute\", \"isAllowed\": true},
          {\"type\": \"admin\", \"isAllowed\": true}
        ],
        \"conditions\": [], \"delegateAdmin\": false
      }
    ]
  }"

# 4. Wait for policy refresh (default: 30 seconds)
sleep 35

# 5. Retry — bob can now create schema
curl -s -o /dev/null -w "%{http_code}\n" -u bob:bobpass \
  -X POST http://localhost:8080/graphspaces/DEFAULT/graphs/hugegraph/schema/vertexlabels \
  -H "Content-Type: application/json" \
  -d '{"name":"testlabel","id_strategy":"DEFAULT"}'
# Expected: 201
```

### Login-time role cache

Each request is decided by Ranger on the real graph space, graph, type and label, so a
policy change applies to requests as soon as the plugin has refreshed its policies. What
HugeGraph decides at login is only whether a user may attempt anything at all (any grant
in any graph space), and that result is cached per user for `auth.ranger.role_cache_expire`
seconds (default `30`; `0` disables the cache). A user who gets a first grant, or loses
the last one, can therefore see the change at login up to that many seconds later, in
addition to the policy refresh interval. Set it in `rest-server.properties`:

```properties
auth.ranger.role_cache_expire=30
```

---

## Observability

### Plugin startup log

```bash
docker logs hugegraph | grep -i ranger
# Should show:
# RangerHugeGraphPlugin started for service 'hugegraph'
# RangerHugeGraphAuthenticator initialised, Ranger service=hugegraph
```

These lines appear more than once (one per plugin instance initialised, e.g. 3 times);
this is expected.

### Policy reload log

```bash
docker logs hugegraph | grep -i "policy"
```

### Check local policy cache

```bash
docker exec hugegraph ls /tmp/ranger/cache/hugegraph/
# hugegraph_hugegraph.json   ← cached policy file
```

### Audit logs

**Ranger Admin audit:** Logged to Solr. View via Ranger Admin UI (Audit tab) or query Solr directly:

```bash
# Query Solr for recent audit events
curl -s 'http://localhost:8983/solr/ranger_audits/select?q=*:*&rows=10' | jq '.response.docs[]'

# Check Solr collection status
curl -s 'http://localhost:8983/solr/admin/cores?action=STATUS&core=ranger_audits' | jq '.status.ranger_audits'
```

**HugeGraph plugin audit:** Logged to file. View from the HugeGraph container:

```bash
docker exec hugegraph tail -f /var/log/ranger/audit/hugegraph_ranger_audit.log
```

Each request is now checked against Ranger with the real graphspace/graph/resource-type/label
being accessed (not a hardcoded wildcard), and the audited access type is populated correctly.
For example, bob reading a vertex with label `person` in graph `hugegraph`/graphspace `DEFAULT`
produces an audit entry like this (abridged and illustrative; real entries carry more
fields):

```json
{"repo":"hugegraph","access":"read","reqUser":"bob","cliIP":null,"action":"read","resource":"DEFAULT/hugegraph/vertex/person","result":1,"agent":"hugegraph","policy":22,"reqData":"DEFAULT/hugegraph/VERTEX/person","enforcer":"ranger-acl","logType":"RangerAudit"}
```

Before the per-request enforcement fix, every entry showed `"access":""`/`"action":null` and a
generic `"resource":"*/*/all/*"` regardless of what was actually accessed. The Ranger Admin
UI's Audit tab shows the same underlying fields under its "Access Type" and "Resource Path"
columns, so use those to confirm real values are now flowing through, e.g.
`Resource Path=DEFAULT/hugegraph/vertex/person`, `Access Type=read`.

**Note on "Resource Type":** unlike Resource Path and Access Type, the audited `resType` /
"Resource Type" column reads `label` for element and schema checks, never
`vertex`/`edge`/`schema`, and `graph` for graph-level checks (listing or getting a graph, whose
Resource Path is just `DEFAULT/hugegraph`). This is not a bug in the plugin —
`RangerDefaultAuditHandler` populates `resType` from `RangerAccessResource.getLeafName()`, the
deepest resource level set on the request (`ranger-servicedef-hugegraph.json` defines
`graphspace → graph → resource-type → label`, and graph-level checks stop at `graph`). HugeGraph's own
notion of resource type (`VERTEX`/`EDGE`/`SCHEMA`/...) is carried instead in the third segment
of the `resource` / "Resource Path" field (`.../vertex/person` above) — that is the field to
check when validating that the real resource type reached Ranger, not "Resource Type".

The `result` field indicates: `1` = allowed, `0` = denied (`RangerDefaultAuditHandler` maps
`RangerAccessResult.getIsAllowed()` to `1`/`0` respectively).

**Audit sampling:** bulk traversal / iterator-based reads (e.g. paging through many vertices or
edges from a single request) do not produce one audit event per element — only a bounded sample
per (user, graphspace, graph, resource-type) window. This avoids multiplying audit-event volume
by thousands per request. Sampling only limits the *audit record*: Ranger still evaluates the
policy for every element (the check runs with auditing off once the sample is used up), so
fine-grained per-label denies keep filtering results during iteration.

---

## Teardown

```bash
docker compose -f docker/hgRangerIntegration/docker-compose.yml down -v   # -v removes volumes (PostgreSQL data)
```

---

## Audit Configuration

Two layers of audit configuration prevent Solr errors:

### 1. Ranger Admin audit (docker-compose.yml + solr-init.sh)

Ranger Admin audits to the `ranger-solr` service. `solr-init.sh` creates the
`ranger_audits` core on startup. The `apache/ranger:2.9.0` image's bundled
`install.properties` already points Ranger Admin at it
(`audit_solr_urls=http://ranger-solr:8983/solr/ranger_audits`). The compose
healthcheck gates Ranger Admin on that core existing, which is what prevents the
`Error running solr query` failures.

`Dockerfile.ranger` adds the HugeGraph plugin jar to Ranger Admin's classpath and
switches it to a Java 17 runtime; it does not touch audit configuration.

### 2. HugeGraph plugin audit (ranger-hugegraph-security.xml)

The HugeGraph Ranger plugin writes each audit event to both destinations:
- `xasecure.audit.is.enabled=true` — enables audit logging
- `xasecure.audit.destination.file=true` — audit to a local file
- `xasecure.audit.destination.file.dir=/var/log/ranger/audit` — log directory
- `xasecure.audit.destination.solr=true` — audit to the `ranger_audits` core on
  `ranger-solr`, which is what the Ranger Admin UI Audit tab and
  `/service/assets/accessAudit` read

Solr delivery is asynchronous, so an event can take up to ~1 minute to appear in Ranger
Admin; the local file is the quicker place to check while testing.

---

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `Error running solr query` / `IOException: ranger-solr:8983` in Ranger Admin logs | The `ranger_audits` Solr core is missing, so Ranger Admin cannot write audits | Check `docker compose -f docker/hgRangerIntegration/docker-compose.yml logs ranger-solr` for `solr-init.sh` errors, then recreate the stack: `docker compose -f docker/hgRangerIntegration/docker-compose.yml down -v && docker compose -f docker/hgRangerIntegration/docker-compose.yml up -d --build` |
| `Authentication failed` (HTTP 401) for `bob`/`alice` although the password is right | Ranger grants the user nothing, usually because the Step 6 policy was rejected with `User name: bob specified in policy does not exist in ranger admin` | Register the users in Ranger (start of Step 6), re-run the policy `curl`, then wait ~30 s for the policy refresh |
| `Error getting policies ... "Unauthenticated access not allowed"` in the HugeGraph log; Ranger policies have no effect | Ranger Admin rejects anonymous policy downloads, so the plugin runs without policies | The `ranger` image must include the `allow.unauthenticated.download.access` patch from `Dockerfile.ranger`: rebuild it and recreate the container (`docker compose -f docker/hgRangerIntegration/docker-compose.yml up -d --build --force-recreate ranger`), then restart `hugegraph` |
| `ClassNotFoundException: RangerHugeGraphAuthenticator` or `NoClassDefFoundError: org/apache/hadoop/conf/Configuration` | Image built without `-Dwith-ranger-plugin`, or with a stale cached layer | Confirm the jar is in the container: `docker exec hugegraph ls lib/ \| grep ranger`. If missing, rebuild: `docker compose -f docker/hgRangerIntegration/docker-compose.yml build --no-cache hugegraph` |
| `ERROR ... RangerScriptConditionEvaluator - failed to initialize condition 'accessed-after-expiry': script engine 'JavaScript' was not created` on each policy refresh | Ranger's built-in expiry condition needs a JavaScript script engine, which the JRE 17 image does not include. Harmless here: no policies use script conditions | None needed; ignore |
| All users denied after Ranger Admin restart | Policy cache missing | Check `/tmp/ranger/cache/hugegraph/` exists and is writable |
| Policy changes not taking effect | Poll interval not elapsed | Default is 30 s; reduce `ranger.plugin.hugegraph.policy.pollIntervalMs` for testing |
| `no service found with name[hugegraph]` when creating a policy | Service instance was never created because `implClass` blocked it | Check the plugin JAR per step 4c (or clear `implClass`), then redo step 4b |
| Policy editor shows no Graph Space / Graph / Resource Type suggestions | Ranger Admin cannot call `RangerHugeGraphService.lookupResource()` — either `implClass` is empty or the plugin JAR is not on Ranger Admin's classpath | Complete step 4c and confirm the `lookupResource` curl there returns `["hugegraph"]`. Resource fields are free-text, so you can always type values manually |
| Code changes have no effect after `docker compose up -d --build hugegraph` (old jar still running) | `Dockerfile.hugegraph` declares `VOLUME /hugegraph-server`, so the whole server dir — including `lib/` — is an anonymous volume that Compose **reuses** when it recreates the container. The rebuilt image is ignored. | Confirm with `docker exec hugegraph ls -l /hugegraph-server/lib/ \| grep ranger` and compare against the image: `docker run --rm --entrypoint sh hugegraph-ranger-local:latest -c 'ls -l lib/ \| grep ranger'`. Fix by recreating the volume: `docker compose -f docker/hgRangerIntegration/docker-compose.yml up -d --build --renew-anon-volumes hugegraph` — note this **wipes the graph data**, so re-run Steps 5-6. To keep the data, `docker cp` the new jar into `/hugegraph-server/lib/` and `docker restart hugegraph` instead |
| Gremlin queries return data the REST API denies; audit log shows `User 'admin'` for Gremlin requests | `conf/gremlin-server.yaml` lacks the `authentication` block (image built from an older `Dockerfile.hugegraph`, or a reused anonymous volume) | Check `docker exec hugegraph grep -A4 authentication conf/gremlin-server.yaml`. Rebuild with `--renew-anon-volumes` (see the `VOLUME` row above), or append the block from Step 2 to `conf/gremlin-server.yaml` and `docker restart hugegraph` |
| Ranger Admin returns 401 | Wrong password | Ranger Admin password is `rangerR0cks!` — hardcoded in the image, not overridable via env var |
| HugeGraph container exits immediately | Bad `rest-server.properties` mount | Run `docker logs hugegraph` and check for config parse errors |
| Ranger Admin slow to start | DB initialisation takes time | The `start_period` is 180 s — wait up to 3 min before assuming a failure |
| Audit log file not appearing | Permissions issue or config not applied | Run `docker exec hugegraph ls -la /var/log/ranger/audit/` to check directory exists and is writable. Rebuild container if config is not applied: `docker compose -f docker/hgRangerIntegration/docker-compose.yml up -d --build` |
| Schema creation returns `400` unexpectedly (e.g. Test 4) | Label name already exists (`ExistedException`, HTTP 400) — not a Ranger denial | Use a name not already created earlier in the guide (e.g. `person2` instead of `person`), or check `/schema/vertexlabels` for existing labels first |
