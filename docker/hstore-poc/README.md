# HStore cold-snapshot PoC topology

This directory is a disposable deployment for the distributed HStore
backup/restore proof of concept tracked by
[hugegraph-toolchain#277](https://github.com/hugegraph/hugegraph-toolchain/issues/277).
It runs one PD, three Store nodes and one Server on a single Docker host.

The topology exists to support a **cold** snapshot: the test runner stops all
five services before copying PD and Store data directories to a host path. It
is not an online backup API and is not intended for production use.

## Requirements

- Docker Engine with Compose v2.
- A Docker memory limit of at least 6 GB. The topology runs five JVMs; lower
  limits can make the Server exit during startup.
- A dedicated, disposable graph. The project has one Server and is expected to
  host only the graph under test.
- A PD REST secret. Every PD, Store and Server process must receive the same
  value in `HG_PD_AUTH_SECRET_KEY`. The secret is never stored in a snapshot.

Pin `HUGEGRAPH_VERSION` to the Server/PD/Store image tag under test. The
default is `latest`; do not mix image versions in one cluster.

## Start and stop

Bash:

```bash
export HG_PD_AUTH_SECRET_KEY="$(openssl rand -hex 24)"
export HUGEGRAPH_VERSION=latest
./start.sh
./stop.sh
```

PowerShell:

```powershell
$env:HG_PD_AUTH_SECRET_KEY = "replace-with-a-local-poc-secret"
$env:HUGEGRAPH_VERSION = "latest"
New-Item -ItemType Directory -Force data\pd,data\store0,data\store1,data\store2 | Out-Null
docker compose up -d --wait --wait-timeout 300
docker compose stop -t 60 server store0 store1 store2 pd
```

The PD REST endpoint is published on `${HG_POC_PD_PORT:-8620}` and the Server
on `${HG_POC_SERVER_PORT:-8080}`. Store nodes join the private Compose network
and do not publish host ports.

On Linux, the data directories must be writable by the image user
`10001:10001`; `start.sh` runs the ownership change when invoked as root.
Windows and Docker Desktop hosts normally use the default directory mapping.

The data directories are ordinary bind mounts:

```text
./data/pd       -> /hugegraph-pd/pd_data
./data/store0   -> /hugegraph-store/storage
./data/store1   -> /hugegraph-store/storage
./data/store2   -> /hugegraph-store/storage
```

To remove the containers, run `docker compose down`. Because the data uses
bind mounts rather than named volumes, `down -v` does not remove those host
directories. Delete `./data` explicitly only when a clean cluster is wanted.

The topology sets the PD default shard count to three, so the test graph has
replicas on all three Store nodes. It sets modest JVM heaps for a workstation;
override `HG_POC_PD_JAVA_OPTS`, `HG_POC_STORE_JAVA_OPTS` or
`HG_POC_SERVER_JAVA_OPTS` if the host has more memory. The Store default also
sets `-Djraft.log_storage.segment.max.size.bytes=4194304`: otherwise JRaft
preallocates 1 GiB segment files for every partition group, which can consume
over 100 GB for even a tiny graph.

## Verify and run the PoC

PD REST queries use HTTP Basic authentication with user `hg` and the configured
secret. Depending on the image version, `/v1/health` may also require this
authentication:

```powershell
curl.exe -fsS -u "hg:$env:HG_PD_AUTH_SECRET_KEY" http://localhost:8620/v1/health
curl.exe -fsS -u "hg:$env:HG_PD_AUTH_SECRET_KEY" http://localhost:8620/v1/stores
curl.exe -fsS http://localhost:8080/versions
```

The snapshot runner is test-scoped in `hugegraph-toolchain`, so the public
`hugegraph snapshot-*` CLI remains unchanged. Follow
`docs/hstore-cold-snapshot-poc.md` in that repository for the opt-in Maven
command. The runner derives its data directories from this Compose file's
location and expects them at `./data/{pd,store0,store1,store2}`.
