# HugeGraph Docker Compose

<!-- TODO: update release image tags and version examples after 1.8.0 is published. -->

## Users

### Choose a topology

Run commands in this directory:

```bash
cd docker
```

| Topology | Compose file | Services | When to use it |
| --- | --- | --- | --- |
| Standalone | `docker-compose.yml` | 1 RocksDB Server + 1 Hubble | Default; start here |
| Minimal HStore | `docker-compose-hstore.yml` | 1 PD + 1 Store + 1 Server + 1 Hubble | Distributed local development |
| HA | `docker-compose-3pd-3store-3server.yml` | 3 PD + 3 Store + 3 Server + 1 Hubble | Reference and evaluation |

Standalone uses `hugegraph/hugegraph:${HUGEGRAPH_VERSION:-latest}`. The HStore topologies use the matching `hugegraph/pd`, `hugegraph/store`, and `hugegraph/server` tags. Hubble is selected independently with `${HUBBLE_IMAGE:-hugegraph/hubble:latest}`.

Server and Store default to [Groovy script policies](../docs/security/groovy-script-policies.md#upgrade-checklist).
On Server, `HG_SERVER_TASK_GREMLIN_TIMEOUT` sets the asynchronous job timeout
in seconds only for PD-managed graphs without an explicit `task.gremlin_timeout`.
File-backed graphs use their own properties.

### Create the authentication environment

Create `.env` once. Replace `replace-with-your-password` with an administrator password that you choose; the command generates and persists a random 32-byte JWT secret. For this simple single-quoted format, do not use a password that contains a single quote or newline.

```bash
(
  set -eu
  command -v openssl >/dev/null
  jwt_secret="$(openssl rand -hex 32)"
  test "${#jwt_secret}" -eq 64
  umask 077
  test ! -e .env || {
    echo ".env already exists; edit it instead of overwriting it" >&2
    exit 1
  }
  pd_secret="$(openssl rand -hex 24)"
  printf "HUGEGRAPH_ADMIN_PASSWORD='%s'\nHUGEGRAPH_AUTH_TOKEN_SECRET='%s'\nHG_PD_AUTH_SECRET_KEY='%s'\n" \
    'replace-with-your-password' "${jwt_secret}" "${pd_secret}" > .env
  # Hubble reads the PD secret from a file, not from .env: generate the untracked properties files the HStore topologies mount.
  HG_PD_AUTH_SECRET_KEY="${pd_secret}" ./set-hubble-pd-password.sh hstore
  HG_PD_AUTH_SECRET_KEY="${pd_secret}" ./set-hubble-pd-password.sh hstore-ha
)
```

Do not commit `.env`. Keeping the same JWT secret preserves authentication tokens when containers are recreated. For authenticated topologies with multiple Server replicas, all replicas receive this same secret. The HA topology fails fast if authentication is enabled without this shared secret.

A non-empty `HUGEGRAPH_ADMIN_PASSWORD` enables Server authentication, and Hubble detects that mode automatically. Omitting the variable or setting it to an empty value disables authentication. Auth-off is only suitable for a trusted local environment; never expose it to a public or untrusted network. Hubble listens on host loopback by default. Set `HUBBLE_PUBLISH_HOST` only behind an HTTPS reverse proxy and trusted network controls.

`HUGEGRAPH_ADMIN_PASSWORD` initializes the built-in `admin` account on its first authenticated startup. Changing `.env` does not rotate an existing administrator password; use the HugeGraph user API for credential changes.

The Server image writes `PASSWORD` to `auth.admin_pa` in the REST configuration.
It writes `HG_SERVER_AUTH_TOKEN_SECRET` to `auth.token_secret` in both REST and
graph configuration. An explicit signing key must be at least 32 bytes. Authentication
string values retain spaces, tabs, backslashes and Unicode through the Server's
properties reader; keep the same signing key on every replica. Use passwords
compatible with the existing authentication protocol and the chart's documented
password constraints. When the signing-key environment variable is omitted,
the image reuses the configured key instead of rotating it.

#### Server bootstrap credentials and mounts

The Server launcher and JVM no longer inherit `PASSWORD`,
`HG_SERVER_AUTH_TOKEN_SECRET` or `PD_AUTH_PASSWORD`. The entrypoint sends the
administrator password to `init-store.sh` on standard input during initialization.
Only the storage readiness check inherits `PD_AUTH_PASSWORD`. When the image
provides `bin/auth-config.sh`, each `set-from-env` call receives only the value
it writes. If a custom startup hook needs a credential, mount a separate
secret file for that hook.

The container specification and PID 1 (`dumb-init`) still retain the original
environment. Processes running as the Server user (UID `10001`), including
the JVM, can read the supplied values from `/proc/1/environ` when procfs
permissions allow it. Restrict access to the runtime, configuration files
and backups. Run only trusted code under the Server UID.

The bundled Compose deployments need no changes. For custom deployments,
check how you supply `conf/rest-server.properties` and
`conf/graphs/hugegraph.properties` before upgrading.

- **Writable directories (recommended).** Give UID `10001` read access to
  both files and write access to their directories. When writing credentials,
  the entrypoint prepares both files privately and replaces them without a
  prompt, even with a TTY. The replacements belong to the Server user with
  mode `0600`. Ordinary settings alone, such as `HG_SERVER_USE_PD`, do not
  trigger this permission change.
- **Shared group.** If another trusted process needs to read the credentials,
  set `HG_SERVER_PRESERVE_CONFIG_GROUP=true` on the Server container. This
  preserves the existing group and mode only for files already set to `0640`
  or `0660`. Use a dedicated group that the Server user belongs to. Members
  can read credentials in shared files and can change files with mode `0660`.
- **Single-file mounts or non-writable directories.** For signing-key updates
  or restarts after authentication has been enabled, the entrypoint can
  update writable regular files in place. Each file must have one hard link.
  Files owned by another user require mode `0660` and the shared-group option.
  Provide writable temporary storage. First-time enablement
  with `PASSWORD` needs writable directories because `enable-auth.sh` replaces
  files. For read-only sources such as a Kubernetes ConfigMap, copy the
  configuration to a writable volume before starting Server.

If an update to either properties file fails while writing credentials, the
entrypoint stops before store initialization and attempts to restore both
originals. Check the logs for recovery paths if restoration fails. In-place
writes can be interrupted. Keep a backup and avoid concurrent writers.

#### Upgrading authentication settings

Older images could change signing keys containing spaces or Unicode, and a
trailing space could hide the following configuration property. On upgrade,
explicitly provide the intended key for those deployments. Tokens signed with
the previous interpreted key require a new login after the correction.

An older image could also initialize a Unicode administrator password incorrectly
when the initializer inherited the C locale. Upgrading or setting `PASSWORD`
again does not repair an existing account's stored password. A working
administrator must rotate it through the user API. This fix provides no automatic
recovery when no administrator identity is usable; preserve the existing data and
arrange account recovery before upgrading.

For the verification commands below, load `.env` into your current shell and set the password:

```bash
set -a; . ./.env; set +a
ADMIN_PASSWORD='the-same-password-used-in-.env'
```

The PD REST API (port 8620, HStore topologies only) requires HTTP Basic auth (`hg:${HG_PD_AUTH_SECRET_KEY}`) for all endpoints except health/readiness probes (`/v1/health`, `/v1/ready`). `HG_PD_AUTH_SECRET_KEY` is shared across PD, Server (`bin/wait-storage.sh`), and Hubble (`conf/hubble/*.local.properties` generated by `./set-hubble-pd-password.sh`).

Verify registered stores in the minimal HStore topology (the HA topology does not publish PD ports; see [Reach PD and Store for debugging](#reach-pd-and-store-for-debugging)):

```bash
curl -u "hg:${HG_PD_AUTH_SECRET_KEY}" http://localhost:8620/v1/stores
```

To regenerate Hubble configuration after modifying `.env`:

```bash
./set-hubble-pd-password.sh hstore      # or hstore-ha
```

### Server heap sizing

The Server launcher sizes its default heap from the smaller of host available memory
and remaining memory under visible cgroup hard limits. It supports cgroup v1/v2,
ancestor limits and custom controller mounts. Charged inactive file cache is counted
as reclaimable when controller statistics are available and consistent. The default heap
uses half that budget, with a 512 MiB minimum and a 32 GiB maximum; startup fails if the budget is below
512 MiB. Native allocations, thread stacks and file caches also consume container
memory, so the heap limit does not bound the process's total memory use.

Explicit heap options still take precedence. For example, use `JAVA_OPTS=-Xmx2g`
for a fixed Server heap in a Docker container, leaving room for other allocations
within its memory limit. Replacing `JAVA_OPTS` also replaces the image's default
options; repeat any defaults you need. JVM container-awareness flags cannot reduce
an explicit `-Xmx` that exceeds the container's limit.

### Standalone

This is the recommended quickstart (requires Docker Compose v2.23.1+ for inline `configs:`).

`docker-compose.yml` is self-contained and binds both Server (`8080`) and Hubble (`8088`) to `127.0.0.1` by default (override with `SERVER_PUBLISH_HOST` / `HUBBLE_PUBLISH_HOST` only behind proper network controls).

Start from a checkout:

```bash
docker compose -f docker-compose.yml up -d --wait
```

Or launch directly without cloning:

```bash
curl -fsSL https://raw.githubusercontent.com/apache/hugegraph/master/docker/docker-compose.yml | docker compose -f - up -d --wait
# Optional: also start Vermeer (hugegraph/vermeer:latest, http://127.0.0.1:6688)
curl -fsSL https://raw.githubusercontent.com/apache/hugegraph/master/docker/docker-compose.yml | docker compose -f - --profile vermeer up -d --wait
# Stop later (include --profile vermeer if you enabled it):
docker compose -p hugegraph-standalone --profile vermeer down
```

To run only Server without Hubble, append `server` (`up -d --wait server`). The optional `vermeer` profile uses `auth=none` and binds only to `127.0.0.1:6688` (override with `VERMEER_PUBLISH_HOST` only behind proper network controls; override image with `VERMEER_IMAGE`).

Status:

```bash
docker compose -f docker-compose.yml ps
```

Open `http://localhost:8088` and sign in as `admin` with the password from `.env`.

<details>
<summary>Verify Server authentication and Hubble</summary>

```bash
curl -fsS http://localhost:8080/versions
test "$(curl -sS -o /dev/null -w '%{http_code}' \
  http://localhost:8080/graphspaces/DEFAULT/graphs)" = 401
test "$(curl -sS -u "admin:${ADMIN_PASSWORD}" -o /dev/null -w '%{http_code}' \
  http://localhost:8080/graphspaces/DEFAULT/graphs)" = 200
curl -fsS http://localhost:8088/about
```

</details>

### Minimal HStore

Start:

```bash
docker compose -f docker-compose-hstore.yml up -d --wait
```

Status:

```bash
docker compose -f docker-compose-hstore.yml ps
```

Open `http://localhost:8088` and sign in as `admin` with the password from `.env`.

<details>
<summary>Verify PD, Store, Server authentication and Hubble</summary>

```bash
curl -fsS http://localhost:8620/v1/health
curl -fsS http://localhost:8520/v1/health
curl -fsS http://localhost:8080/versions
test "$(curl -sS -o /dev/null -w '%{http_code}' \
  http://localhost:8080/graphspaces/DEFAULT/graphs)" = 401
test "$(curl -sS -u "admin:${ADMIN_PASSWORD}" -o /dev/null -w '%{http_code}' \
  http://localhost:8080/graphspaces/DEFAULT/graphs)" = 200
curl -fsS http://localhost:8088/about
```

</details>

### PD health and readiness

PD's `/v1/ready` returns HTTP 503 while it cannot serve through a Raft quorum.
`/v1/health` remains HTTP 200 during an election or temporary quorum loss, but
returns HTTP 503 after a fatal Raft error or state-machine shutdown. Both health
responses retain the empty text body. Probes read cached state without waiting
for the Raft node lock.

A failed snapshot, for example after the PD disk fills, leaves JRaft in a terminal
error state. Free disk space before restarting the affected PD; freeing space
alone does not reinitialize its Raft node. Configure liveness against `/v1/health`
with an image containing this fix and gate traffic on `/v1/ready` using an external
readiness gate. The shipped Compose `service_healthy` dependencies still use
`/v1/health`; they do not wait for PD quorum readiness. Older images
still need the single-PD readiness-based liveness workaround supplied by the Helm chart.

### Stop or remove a deployment

`stop` keeps containers and data; `down` removes containers and networks but keeps data. **`down -v` also deletes all topology data.**

| Topology | Action | Command |
| --- | --- | --- |
| Standalone | Stop | `docker compose -f docker-compose.yml stop` |
| Standalone | Remove; keep data | `docker compose -f docker-compose.yml down` |
| Standalone | **Remove with data** | `docker compose -f docker-compose.yml down -v` |
| Minimal HStore | Stop | `docker compose -f docker-compose-hstore.yml stop` |
| Minimal HStore | Remove; keep data | `docker compose -f docker-compose-hstore.yml down` |
| Minimal HStore | **Remove with data** | `docker compose -f docker-compose-hstore.yml down -v` |
| HA | Stop | `docker compose -f docker-compose-3pd-3store-3server.yml stop` |
| HA | Remove; keep data | `docker compose -f docker-compose-3pd-3store-3server.yml down` |
| HA | **Remove with data** | `docker compose -f docker-compose-3pd-3store-3server.yml down -v` |

For source builds, keep both `-f` arguments for every lifecycle command (see [Developers](#developers)).

### HA reference

<details>
<summary>Deploy and verify the 3 PD + 3 Store + 3 Server topology</summary>

The HA topology is resource-intensive. Running it locally is not required on resource-constrained machines, but its Compose configuration must always render successfully. Default CI validates the HA configuration through render checks, not a running HA cluster.

Start:

```bash
docker compose -f docker-compose-3pd-3store-3server.yml up -d --wait
```

If Server needs more than the default 120 seconds to become ready on a busy host, add this line to `.env`:

```properties
HG_SERVER_STARTUP_TIMEOUT_S=300
```

Compose then uses it for every later `up`, including the restart and the update below. A value exported in the shell takes precedence, and a value in front of a command counts only for that command.
This example gives each Server up to 300 seconds for REST readiness. Allow extra time for backend initialization.
Keep `--wait` and check the health of each service.

Status:

```bash
docker compose -f docker-compose-3pd-3store-3server.yml ps
```

Only the three Servers (`8080`, `8081`, `8082`) and Hubble (`8088`, loopback) publish host ports. PD and Store join the internal `hg-backend` network only; Servers and Hubble join both `hg-backend` and `hg-frontend`.

Use a current `latest` image, or 1.8.0 or newer once it is published. The 1.7.0 Server image ignores the variables for PD registration, the listen address and the shared token secret.

Verify the published Server endpoints, Server authentication, and Hubble:

```bash
for port in 8080 8081 8082; do
  curl -fsS "http://localhost:${port}/versions"
  test "$(curl -sS -o /dev/null -w '%{http_code}' \
    "http://localhost:${port}/graphspaces/DEFAULT/graphs")" = 401
  test "$(curl -sS -u "admin:${ADMIN_PASSWORD}" -o /dev/null \
    -w '%{http_code}' \
    "http://localhost:${port}/graphspaces/DEFAULT/graphs")" = 200
done
curl -fsS http://localhost:8088/about
```

Open `http://localhost:8088` and sign in as `admin` with the password from `.env`.

#### Restart the cluster

To restart the whole cluster, stop it and start it again. Named volumes keep the data:

```bash
docker compose -f docker-compose-3pd-3store-3server.yml stop
docker compose -f docker-compose-3pd-3store-3server.yml up -d --wait
```

`up` waits for every PD to be healthy before it starts the Stores. `docker compose restart` does not wait, and a Store that starts before PD has elected a leader can log `PD unreachable` and stay unhealthy. PD health does not prove that a leader exists, so check for this after `up` or a host reboot too. If it happens, wait until `/v1/ready` returns HTTP 200 on PD (see the next section), then restart the Stores:

```bash
docker compose -f docker-compose-3pd-3store-3server.yml restart store0 store1 store2
```

#### Reach PD and Store for debugging

Run `curl` inside the containers. These commands need `.env` loaded into the shell, as shown above:

```bash
(
  ha() { docker compose -f docker-compose-3pd-3store-3server.yml "$@"; }
  for node in pd0 pd1 pd2; do
    ha exec -T "$node" curl -fsS http://localhost:8620/v1/ready ||
      { printf 'PD readiness check failed: %s\n' "$node" >&2; exit 1; }
    echo
  done
  for node in store0 store1 store2; do
    ha exec -T "$node" curl -fsS http://localhost:8520/v1/health ||
      { printf 'Store health check failed: %s\n' "$node" >&2; exit 1; }
  done
  # PD REST with its credential: members, stores, partitions
  ha exec -T pd0 curl -fsS -u "hg:${HG_PD_AUTH_SECRET_KEY}" http://localhost:8620/v1/members || exit 1
  ha exec -T pd0 curl -fsS -u "hg:${HG_PD_AUTH_SECRET_KEY}" http://localhost:8620/v1/stores || exit 1
  ha exec -T pd0 curl -fsS -u "hg:${HG_PD_AUTH_SECRET_KEY}" http://localhost:8620/v1/partitions
)
```

To use a tool that the images do not contain, start it in a temporary container on the backend network, for example to check that a gRPC port answers. Compose prefixes the network name with the project name:

```bash
docker run --rm --network hugegraph-3x3_hg-backend busybox:1.37 nc -zv pd0 8686
```

Adding `ports:` to a PD or Store service has no effect while the service is only on `hg-backend`, because Docker does not publish ports from an internal network.

#### Partition replicas

A new HA cluster keeps three replicas of each partition: every PD starts with `-Dpartition.default-shard-count=3` in `JAVA_OPTS`. Keep that flag if you add your own JVM options. In `/v1/partitions`, each partition should list three shards, one per Store.

PD saves the replica count the first time a cluster starts and ignores the flag afterwards. A cluster created by an earlier version of this file therefore keeps one replica per partition when you switch to the new file.

You cannot raise the count of such a cluster on three Stores. PD accepts at most `12 x active Stores / partition groups` replicas, rounded down. The number must also be odd and not higher than the number of active Stores. 12 is the default `partition.store-max-shard-count`, which PD also saved at the first start. The old defaults created 36 partition groups, so three Stores allow only one replica (`12 x 3 / 36 = 1`), and PD rejects `shardCount=3`.

To check your cluster, load `.env` into the shell and read `storeSize` (active Stores) and `partitionSize` (partition groups):

```bash
docker compose -f docker-compose-3pd-3store-3server.yml exec -T pd0 \
  curl -fsS -u "hg:${HG_PD_AUTH_SECRET_KEY}" http://localhost:8620/
```

To get three replicas, export the data and check the export. Keep a copy of the old volumes if you may need to go back. Then run `down -v`, which permanently deletes the old data, start the cluster again from this file, and load the data into it. Changing the replica count of a running cluster is a separate migration, which this Compose file does not perform.

#### Update an existing HA deployment

Earlier versions of this file used a single `hg-net` network and published the PD and Store ports. Run `down` without `-v` with the old file, then start with the new one; the named volumes and their data stay in place. For registry images, pull the updated images before starting: an older cached Server image can ignore `HG_SERVER_URLS_TO_PD` and register an unusable address in PD, or not register at all.

```bash
docker compose -f docker-compose-3pd-3store-3server.yml down
# update the file, then
docker compose -f docker-compose-3pd-3store-3server.yml pull
# if an image that ran as root wrote the volumes, change their owner now (see "Container user")
docker compose -f docker-compose-3pd-3store-3server.yml up -d --wait
```

For locally built images, rebuild PD, Store and Server from the updated source with the tag you use for `HUGEGRAPH_VERSION`.
Return to `docker/` and use `docker compose -f docker-compose-3pd-3store-3server.yml pull hubble` if Hubble comes from a registry.
Keep the local tag in `.env` or set it on `up` (for example, `HUGEGRAPH_VERSION=local`). This prevents Compose from selecting the default registry tag.

The ownership change is described in [Container user](#container-user).

Move any client that used PD ports `8620`-`8622` and `8686`-`8688`, or Store ports `8500`-`8502`, `8510`-`8512` and `8520`-`8522`, on the host to a Server port, or run it on `hg-backend`.

</details>

### Select image versions

<details>
<summary>Pin HugeGraph and Hubble images independently</summary>

Set a HugeGraph release for Server, PD, and Store without changing Hubble:

```bash
HUGEGRAPH_VERSION=1.7.0 \
docker compose -f docker-compose-hstore.yml up -d
```

Do not start a newer version later on the same PD and Store volumes, read [Data persistence](#data-persistence) first. The default version is `latest`, so set `HUGEGRAPH_VERSION=1.7.0` for every later `up` too.

Select Hubble independently:

```bash
HUBBLE_IMAGE=hugegraph/hubble:latest \
docker compose -f docker-compose.yml up -d
```

The Hubble `latest` image is expected to work with HugeGraph Server 1.7 and Server `latest`; compatibility with versions older than 1.7 is not promised. Pin immutable image references when reproducibility is required.

</details>

### Data persistence

Each topology creates its own Compose networks and named volumes. No network or volume needs to be created in advance.

**Upgrading PD and Store data from 1.7.0:** HugeGraph 1.8.0 includes an upgrade check and an in-place GraphID conversion procedure. Follow the upgrade instructions included with 1.8.0. If the data cannot be converted in place, export each graph using HugeGraph 1.7.0 and restore it into a new deployment.

Before upgrading, stop all writes and back up PD and every Store, including the Raft data. Keep the backup until the new deployment has been fully verified.

For containers created by the 1.7.0 Compose files or plain `docker run`, data may reside in anonymous volumes. Preserve those volumes before recreating containers. In particular, do not stop a container started with `--rm`, or run `down -v` / `docker volume prune` before verifying the new deployment.

For detailed steps to preserve anonymous volumes and migrate Standalone RocksDB data into a named volume, see [Docker data migration](data-migration.md).

<details>
<summary>Data locations inside the containers</summary>

Standalone stores RocksDB data at `/hugegraph-server/rocksdb-data`. The HStore topologies keep PD and Store data in topology-local volumes. Hubble uses `jdbc:h2:file:/hubble/data/hubble;DB_CLOSE_ON_EXIT=FALSE` and stores uploaded files under `/hubble/data/upload-files`.

</details>

`docker compose down` keeps named-volume data. `docker compose down -v` intentionally deletes it.

### Container user

The PD, Store and Server images run as the non-root user `hugegraph`, UID/GID `10001:10001`. A new named volume mounted at a directory the image already has (the application directory, `pd_data`, `storage`, `rocksdb-data` or `logs`) starts out owned by that user; one mounted anywhere else, such as a custom `HG_PD_DATA_PATH` or `HG_STORE_DATA_PATH`, starts out owned by root and needs the `chown` below. A host directory used as a bind mount must be writable by UID `10001` (`sudo chown 10001:10001 <dir>`). Mounted files normally need only read access. For Server configuration edited by the entrypoint, see [Server bootstrap credentials and mounts](#server-bootstrap-credentials-and-mounts). Use `docker exec -u 0` for root access while debugging.

<details>
<summary>Upgrading data written by an image that ran as root</summary>

**Not for PD and Store data of 1.7.0, or of a `latest` image built before 26 August 2026.** With the right owner a newer Store can start on it, and rows can be lost later. Read [Data persistence](#data-persistence) instead. Read it first also for a 1.7.0 container without a data volume, and do not run `down` before that.

For all other data: images built before this change, including 1.7.0 and earlier and older `latest` builds, run as root, so their volumes are owned by root and the new image fails with `Permission denied` on its first write. Stop the topology with `docker compose ... down` (not `down -v`), then change the owner of each data volume once with the new image:

```bash
docker run --rm -u 0 --entrypoint chown -v <volume>:/data <new-image> -R 10001:10001 /data
```

List the volumes with `docker volume ls`; Compose prefixes each name with the project name. Then start again with `docker compose ... up -d`. Do not upgrade running containers with a plain `up -d`: Compose reattaches the anonymous volume that holds the previous image's root-owned application directory. Run `down` first, or use `up -d --renew-anon-volumes`.

On Kubernetes, set `fsGroup: 10001` (optionally with `fsGroupChangePolicy: OnRootMismatch`) in the pod security context so the user can write volumes created by older images. The [Helm chart](../helm/hugegraph) sets this for PD and Store unless their `podSecurityContext` sets `fsGroup`, also on releases upgraded with `--reuse-values`; see [Upgrade and verify](../helm/hugegraph/README.md#upgrade-and-verify).

</details>

### Server service identity

Server image builds containing this configuration mapping accept
`HG_SERVER_SERVICE_ID` and `HG_SERVER_GRAPHSPACE`, which write `server.service_id` and `server.graphspace`
in `conf/rest-server.properties`. A property keeps its existing value when both
its `HG_SERVER_*` variable and its older name are unset or empty; the shipped
defaults are both `DEFAULT`.
The older `SERVICE_ID` and `GRAPH_SPACE` variables emitted by the Kubernetes driver
are also accepted. A non-empty `HG_SERVER_*` value takes precedence over its older name.
These container identity inputs accept printable ASCII (bytes 0x20–0x7E);
spaces and backslashes in service IDs round-trip unchanged. Non-ASCII and control
characters are rejected before the entrypoint writes configuration, because the
Server reads properties using ISO-8859-1. This is the container input's
serialization limit; it does not change the core service-name contract.
The full service ID, including `/` and `-`, is retained when service metadata is
reloaded or its graph space is cleared.
`HG_SERVER_GRAPHSPACE` and a migrated `GRAPH_SPACE` must also match the Server
API graph-space rule: `DEFAULT`, or up to 48 lowercase letters, digits and
underscores, starting with a letter. Invalid environment values are rejected
before writing configuration; existing mounted properties are preserved.

For a PD-backed Server, add the variables to the Server container's environment,
for example `HG_SERVER_SERVICE_ID=analytics` and `HG_SERVER_GRAPHSPACE=team_a`.
Create `team_a` in the existing cluster before starting the assigned Server;
these settings do not create graph spaces. The Compose files do not pass these
variables through from the host, so add explicit `environment:` entries to a
local Compose override. The Helm chart exposes the same settings as
[`server.serviceId` and `server.graphSpace`](../helm/hugegraph/README.md#server-service-identity).

Use a chart and Server image from the same source version containing these
mappings. Older release images without them do not apply these environment
values; select the matching image build explicitly.
The Server's existing `SERVICE_ID` normalization (`GraphManager.serviceId()`) is
unchanged and can map different raw names to the same identifier. Select
`GRAPHSPACE` and the complete raw `SERVICE_NAME` in discovery queries;
identifier-only lookup does not provide a uniqueness or isolation guarantee.

This selects the Server's PD service metadata. It does not change
`server.path_graphspace` for REST paths that omit `/graphspaces/<name>`, or
configure Hubble's chosen service. Actual non-default service discovery,
authentication and graph-space isolation still require verification with a
running Linux cluster.

### Server logs and crash files

The Server container owns its foreground launcher and returns the JVM's exit status after startup,
including 0 for a normal exit and 137 when the JVM is killed with SIGKILL. TERM and INT request
shutdown through the launcher using TERM, which shuts down and reaps the JVM; the entrypoint returns
143 and 130 respectively.
The startup REST check still uses `HG_SERVER_STARTUP_TIMEOUT_S`, and HStore partition checks still
run after readiness. Shutdown interrupts a stalled readiness probe or pending partition check and
reaps its polling processes.
The partition poll and its final `/v1/partitions` diagnostic each have a separate
`WAIT_PARTITION_TIMEOUT_S` budget (120 seconds by default). If the JVM exits while the
final diagnostic is stalled, the entrypoint observes its exit after that request finishes
or reaches this bound; it does not monitor the JVM immediately during the diagnostic.
A startup timeout requests termination and returns 1 without waiting for an
unresponsive JVM beyond the startup deadline; container termination cleans up remaining processes.
Graceful shutdown requires the JVM to respond to TERM; forceful OOM and orchestrator shutdown testing
needs a Linux environment.

This section describes images built from current master. Images from 1.7.0 and earlier do not set `STDOUT_MODE`: `docker logs` shows only the entrypoint's output, and the service logs stay in `logs/` inside the container.

Both Server images (`hugegraph/hugegraph` and `hugegraph/server`) write the HugeGraph log to container stdout. WARN and above from Hadoop, ZooKeeper, SOFA, Netty and Commons also reaches stdout. INFO from Hadoop, Netty and Commons, the audit log and the slow-query log stay in files only; ZooKeeper and SOFA log nothing below WARN. Errors that `hugegraph-server.sh` reports before Java starts, such as an unsupported JDK or too little free memory, and fatal bootstrap errors go to stderr and, when `logs/` can be written, also to `hugegraph-server.log`. Earlier entrypoint steps, such as `init-store.sh` in the HStore image, report to stderr only. Either way, when a Server exits during startup, `docker logs` or `kubectl logs --previous` shows why. When the JVM starts, it also prints `Picked up JAVA_TOOL_OPTIONS: ...` with the crash-file defaults below; a start that fails its preflight checks exits before that.

`/hugegraph-server/logs` holds `hugegraph-server.log`, JVM crash logs (`hs_err_pid<pid>_<host>_<launch time>.log`) and out-of-memory heap dumps (`heapdump_<host>_<launch time>/java_pid<pid>.hprof`), where `<launch time>` is the container's local time as `YYYYMMDD-HHMMSS`. Each start gets its own `heapdump_*` directory, so the Server and the JVMs it starts, such as computer jobs, write separate dumps. HotSpot names each dump and crash log after the JVM's PID, so a JVM that reuses the PID of an earlier one from the same start cannot write its dump, and its crash log replaces the earlier one's. The host name (on Kubernetes, the pod name, or `spec.hostname` when that is set) and a `-1`, `-2`, ... counter keep names from clashing; the counter also separates pods that share a host name. If the directory cannot be created, for example on a full volume, the Server still starts and dumps go to `logs/` itself as `java_pid<pid>.hprof`. That is best effort: a full volume may have no room for the dump either, and a restarted container that reuses a PID cannot write over an earlier dump with the same name. If the logs path contains a double quote or `%`, the launcher warns and heap dumps go to `logs/` itself, with no per-launch directory and no crash log default; the `JAVA_TOOL_OPTIONS` opt-out below still applies. A path that contains both quote characters gets no heap dump default at all.

Both images declare `VOLUME /hugegraph-server`, so `docker restart` and a Compose recreate keep the files in that anonymous volume. `docker compose down` leaves the volume behind but the next `up` does not attach it, so the files become hard to reach and keep using disk. A later `docker compose down -v` does not remove that orphaned volume either, since it only removes anonymous volumes of the containers it removes; note the volume name with `docker inspect` before `down` and delete it with `docker volume rm <name>`, or stop with `docker compose down -v` in the first place. Avoid `docker volume prune` for this: it deletes every unused anonymous volume on the Docker host, including other projects' data. Mount a named volume or a bind mount at `/hugegraph-server/logs` to keep the files reachable. Kubernetes starts a new container on every restart and does not turn the image's `VOLUME` into a pod volume, so mount an `emptyDir` or a PersistentVolumeClaim at `/hugegraph-server/logs`; for a PersistentVolumeClaim, set `fsGroup: 10001` in the Server pod security context so the non-root user can write it. Give each pod its own volume, or a per-pod directory on a shared PVC: crash files get distinct names, but `hugegraph-server.log`, the audit log and the slow-query log have fixed names, and pods sharing them would roll them over for each other. For a per-pod directory, pass the pod name in through the Downward API and use it in `subPathExpr` (the Helm chart sets neither):

```yaml
env:
  - name: POD_NAME
    valueFrom:
      fieldRef:
        fieldPath: metadata.name
volumeMounts:
  - name: server-logs
    mountPath: /hugegraph-server/logs
    subPathExpr: $(POD_NAME)
```

The Helm chart in [`helm/`](../helm/hugegraph) does not mount a logs volume yet, so with it these files are lost when a container restarts.

A heap dump can be as large as the JVM heap. Every start uses a new directory and the JVMs a Server starts can dump too, so a Server that keeps running out of memory fills the volume with heap-sized files. Size the volume for the dumps you want to keep plus the logs, and keep it within any `ephemeral-storage` limit or `emptyDir` `sizeLimit`: eviction deletes an `emptyDir` together with the dump in it. Do not use an `emptyDir` with `medium: Memory`, which counts against the memory limit. A liveness probe that restarts the pod while a large dump is being written leaves a truncated file.

The launcher never deletes dumps or `heapdump_*` directories. Each start that gets as far as starting Java leaves a directory behind, empty unless something ran out of memory; the launcher keeps it because a computer-job JVM can go on using it after its Server exits. Move or delete old directories once no HugeGraph JVM from that launch is running, but never the newest one of a running Server: without its directory, the next dump is written as a file with that name and later dumps from that launch fail.

To turn heap dumps off for every JVM, set `JAVA_TOOL_OPTIONS=-XX:-HeapDumpOnOutOfMemoryError`, which also keeps the image's default `JAVA_OPTS`. Set it in the container's environment, not in the host shell: `docker run -e JAVA_TOOL_OPTIONS=...`, an `environment:` entry on the Server service in Compose (the shipped Compose files do not pass it through), or `env` on the container in Kubernetes. Putting the flag in `JAVA_OPTS` turns dumps off for the Server JVM only, because the JVMs it starts do not see its command line, and setting `JAVA_OPTS` replaces the image default (`-XX:+UseContainerSupport -XX:MaxRAMPercentage=50 ...`), so repeat those flags. Either way, each start still creates its empty `heapdump_*` directory, unless creating it failed or the logs path contains a double quote or `%`.

### JVM thread creation failures during startup

If startup reports `pthread_create failed (EPERM)`, the host may be denying the
JVM's thread-creation syscall through its seccomp profile or another security
policy. HotSpot prints this warning to its stdout (the container log with
`STDOUT_MODE=true`), while its crash file may contain only the generic
`Cannot create worker GC thread` message. After an initialization or Server
readiness failure, the entrypoint checks new crash files and newly appended
Server log output and prints possible causes without changing the exit code.
With `STDOUT_MODE=false`, it scans newly written `logs/hugegraph-server-stdout.log`
bytes before crash files, so a generic crash header cannot hide the EPERM warning.
Check the preceding JVM output for the specific error. Crash files left by
previous starts do not trigger the hint.

To confirm a seccomp restriction, retry the same container with
`--security-opt seccomp=unconfined`. Use a compatible Docker/runtime seccomp profile
for normal operation. EPERM indicates a security denial, not a process-limit
failure. If the JVM instead reports EAGAIN, inspect process/thread limits and
use `--ulimit nproc=65535:65535` if appropriate. The startup helper also recognizes
`pthread_create failed (EAGAIN)` without an accompanying GC worker error. A generic
`Cannot create worker GC thread` message alone does not distinguish seccomp
denial from insufficient memory or process/thread limits. Check the container's
memory budget and the preceding JVM output. The entrypoint changes neither
the host security policy nor the container limits.

## Developers

### Images and Compose files

| Image | Build file |
| --- | --- |
| `hugegraph/hugegraph` (standalone RocksDB Server) | `hugegraph-server/Dockerfile` |
| `hugegraph/server` (HStore Server) | `hugegraph-server/Dockerfile-hstore` |
| `hugegraph/pd` | `hugegraph-pd/Dockerfile` |
| `hugegraph/store` | `hugegraph-store/Dockerfile` |

Hubble is built from the separate HugeGraph Toolchain repository and is selected here with `HUBBLE_IMAGE`.

`docker-compose.dev.yml` is a thin source-build override for minimal HStore. It reuses the base services, networks, volumes, health checks, and Hubble. See the topology table above for the other Compose files.

Build and start the minimal topology from local source:

```bash
docker compose \
  -f docker-compose-hstore.yml \
  -f docker-compose.dev.yml \
  up -d --build --wait
```

Use both files for every later lifecycle command, for example:

```bash
docker compose \
  -f docker-compose-hstore.yml \
  -f docker-compose.dev.yml \
  down
```

The development overlay builds `hugegraph/pd:dev`, `hugegraph/store:dev`, and `hugegraph/server:dev`. To reuse those local images and a locally built Hubble without pulling replacements:

```bash
HUGEGRAPH_VERSION=dev \
HUGEGRAPH_PULL_POLICY=never \
HUBBLE_IMAGE=local/hugegraph-hubble:test \
HUBBLE_PULL_POLICY=never \
docker compose -f docker-compose-hstore.yml up -d --wait
```

### Image build arguments and cache refresh

Run image builds from the **repository root**. Direct Dockerfile builds and Bake use the same defaults: build the Server, PD, and Store distributions plus their dependencies (`-pl ... -am`), and reuse the OS package layer across source changes.

```bash
docker build -f hugegraph-server/Dockerfile -t hugegraph-standalone:local .
```

| Argument | Purpose |
| --- | --- |
| `MAVEN_PROJECTS` | Override the module selection; retain all three distributions required by the shared build and archive cleanup. |
| `MAVEN_ARGS` | Pass other Maven options. |
| `RUNTIME_DEPS_EPOCH` | Change the value to refresh cached OS packages without invalidating the Maven build stage. Default: `1`. |
| `HG_UID`, `HG_GID` | UID and GID of the non-root `hugegraph` user that runs the image. Default: `10001`. The Helm chart's `fsGroup` default assumes `10001`. Bake does not read these from the environment; pass `--set '*.args.HG_UID=<uid>'`. |

<details>
<summary>Custom modules, package refresh, and cache behavior</summary>

Bake accepts these arguments as environment variables. For example, add the PD CLI to the three distributions:

```bash
MAVEN_PROJECTS=':hugegraph-dist,:hg-pd-dist,:hg-store-dist,:hg-pd-cli' \
docker buildx bake -f docker/bake.hcl
```

Refresh OS packages by changing the epoch; keep that value for subsequent builds and choose a new value for the next refresh:

```bash
RUNTIME_DEPS_EPOCH=2 docker buildx bake -f docker/bake.hcl
```

For direct Dockerfile builds, pass the same options with `--build-arg`:

```bash
docker build -f hugegraph-server/Dockerfile \
  --build-arg RUNTIME_DEPS_EPOCH=2 \
  --build-arg MAVEN_PROJECTS=':hugegraph-dist,:hg-pd-dist,:hg-store-dist,:hg-pd-cli' \
  -t hugegraph-standalone:local .
```

The runtime stage installs packages before copying application artifacts, so source changes can reuse that layer from local or imported registry caches. Cached apt steps do not check for package updates. Changes to the epoch, base image digest, or installation instructions refresh the layer. Bake registry cache export is opt-in (`EXPORT_CACHE=true`).

`COPY . .` still includes sources outside the selected modules, so unrelated edits can invalidate the Maven layer. Build-context narrowing is a follow-up: preserve reactor POMs, custom module selections, and assembly inputs; do not exclude entire module directories blindly.

</details>

### Hubble configuration

<details>
<summary>Topology discovery settings and container paths</summary>

The three small files under `conf/hubble/` contain only topology-specific discovery settings and container paths:

- `conf/hubble/standalone.properties` uses direct Server mode (standalone `docker-compose.yml` now embeds the same properties inline via Compose `configs:`; this file is retained for existing docs and scripts).
- `conf/hubble/hstore.properties.example` uses one PD and one Store REST target.
- `conf/hubble/hstore-ha.properties.example` uses all three PD peers and all three allowed Store REST targets.

The two HStore topologies mount the generated `*.local.properties` next to these examples (see `set-hubble-pd-password.sh`), never the examples themselves, so the PD secret stays out of tracked files.
Docker also excludes those generated files and their backups from the build context.

Hubble detects Server authentication through the Server API. Do not add an `auth.enabled` property or duplicate auth-on/auth-off configurations.

</details>

### Render and smoke checks

<details>
<summary>Contributor checks: render all topologies and run smoke tests</summary>

Render every topology with auth-on inputs before submitting a change:

```bash
bash test-compose.sh render
```

The HA render is mandatory even when local resources are insufficient to start its ten containers.
It fails if a PD or Store service in the HA file publishes a host port or leaves the backend network.
The render mode also checks loopback binding for the tracing example. Each test run generates its
own Hubble configs under a temporary directory and leaves the checkout's local property files
untouched. HStore smoke tests mount the test copy. The script removes its test files on exit.

Run auth-on smoke checks for standalone and minimal HStore:

```bash
bash test-compose.sh smoke
```

Run the required local auth-off checks separately:

```bash
bash test-compose.sh smoke-auth-off
```

The auth-off mode is intentionally excluded from the default CI matrix and must remain on a trusted local machine. Both smoke modes remove only the isolated Compose projects and volumes that they create.

</details>
