# Deploy HugeGraph Server with Docker

<!-- TODO: update release image tags and version examples after 1.8.0 is published. -->

> Note:
>
> 1. The HugeGraph Docker image is a convenience release, not an official ASF distribution artifact. See the [ASF Release Distribution Policy](https://infra.apache.org/release-distribution.html#dockerhub) for details.
>
> 2. Use release tags (for example, `1.7.0`) for stable deployments. Use `latest` only for development or testing.

## 1. Deploy

Use Docker to quickly start a standalone HugeGraph Server with RocksDB.

1. Using `docker run`

   Use `docker run -itd --name=graph -p 8080:8080 hugegraph/hugegraph:1.7.0` to start hugegraph server.

2. Using `docker compose`

   To deploy only the server, use `docker compose up -d`. The compose file is as follows:

    ```yaml
    version: '3'
    services:
      graph:
        image: hugegraph/hugegraph:1.7.0
        ports:
          - 8080:8080
    ```

## 2. Create Sample Graph on Server Startup

To preload sample data on startup, set `PRELOAD=true`.

To customize the preload, mount your own Groovy script. Images built from this version run as UID `10001`, so the script must be readable by that user; see [Container user](../../../docker/README.md#container-user).

1. Using `docker run`

   Use `docker run -itd --name=graph -p 8080:8080 -e PRELOAD=true -v /path/to/script:/hugegraph-server/scripts/example.groovy hugegraph/hugegraph:1.7.0`
   to start hugegraph server.

2. Using `docker compose`

   Use `docker compose up -d` to start quickly. The compose file is below. [example.groovy](https://github.com/apache/hugegraph/blob/master/hugegraph-server/hugegraph-dist/src/assembly/static/scripts/example.groovy) is a predefined script. Replace it with your own script to preload different data:

    ```yaml
    version: '3'
    services:
      graph:
        image: hugegraph/hugegraph:1.7.0
        environment:
          - PRELOAD=true
        volumes:
          - /path/to/script:/hugegraph-server/scripts/example.groovy
        ports:
          - 8080:8080
    ```

3. Using `start-hugegraph.sh`

   If you deploy HugeGraph Server without Docker, you can also pass `-p true` to `bin/start-hugegraph.sh`.

## 3. Enable Authentication

1. Using `docker run`

   Use `docker run -itd --name=graph -p 8080:8080 -e AUTH=true -e PASSWORD=xxx hugegraph/hugegraph:1.7.0` to enable authentication.

2. Using `docker compose`

   Set the environment variables in the compose file:

    ```yaml
    version: '3'
    services:
      server:
        image: hugegraph/hugegraph:1.7.0
        container_name: graph
        ports:
          - 8080:8080
        environment:
          - AUTH=true
          - PASSWORD=xxx
    ```

## 4. Run OpenTelemetry

> CAUTION:
>
> The `docker-compose-trace.yaml` uses Grafana and Grafana Tempo, both of which are licensed under [AGPL-3.0](https://www.gnu.org/licenses/agpl-3.0.en.html). Use this template for testing only.
>

When `HG_TRACE_HOST_IP` is unset or empty, the published Tempo, Prometheus and
Grafana ports bind to `127.0.0.1`. With that default, open Grafana at
`http://127.0.0.1:3000`. If you set `HG_TRACE_HOST_IP` to a Docker host IP address,
use that address in the Grafana URL. Put IPv6 addresses in square brackets in
the URL. For example, `HG_TRACE_HOST_IP=::1` uses `http://[::1]:3000` on an
IPv6-enabled host.

Keep the default binding when using the bundled Server launcher, which sends
traces to `127.0.0.1:4317`. Use a different binding with clients that let you
configure the trace endpoint.

Grafana grants anonymous administrator access in this example. Configure
authentication and network access controls for the services before binding a
non-loopback address. Older Docker Engines may expose loopback-published ports
to machines on the same network segment. See [Docker's port-publishing documentation](https://docs.docker.com/engine/network/port-publishing/#publishing-ports).

1. Start the OpenTelemetry collector

    ```bash
    # Run from the repository root
    docker compose -f hugegraph-server/hugegraph-dist/docker/example/docker-compose-trace.yaml -p hugegraph-trace up -d
    ```

2. Enable the OpenTelemetry agent

    ```bash
    ./start-hugegraph.sh -y true
    ```

3. Stop the OpenTelemetry collector

    ```bash
    # Run from the repository root
    docker compose -f hugegraph-server/hugegraph-dist/docker/example/docker-compose-trace.yaml -p hugegraph-trace stop
    ```

4. References

    - [What is OpenTelemetry](https://opentelemetry.io/docs/what-is-opentelemetry/)

    - [Tempo in Grafana](https://grafana.com/docs/tempo/latest/getting-started/tempo-in-grafana/)

## 5. Distributed Cluster (PD + Store + Server)

For a full distributed HugeGraph cluster with PD, Store, and Server, use the
3-node compose file in the `docker/` directory at the repository root.

**Prerequisites**: Allocate at least **12 GB** memory to Docker Desktop
(Settings → Resources → Memory). The cluster runs 9 JVM processes.

```bash
cd docker
HUGEGRAPH_VERSION=1.7.0 docker compose -f docker-compose-3pd-3store-3server.yml up -d
```

See [docker/README.md](../../../docker/README.md) for the full setup guide,
environment variable reference, and troubleshooting.

With `usePD=true` (`HG_SERVER_USE_PD`), a Server registers its REST address in
PD. By default that is `restserver.url` (`HG_SERVER_REST_URL`). To register a different list instead, for example the
addresses clients reach through a Kubernetes Service, set both of these on the
Server container:

| Variable | Property in `rest-server.properties` |
|---|---|
| `HG_SERVER_URLS_TO_PD` | `server.urls_to_pd`, a comma-separated list such as `http://hg-0.hg:8080,http://hg-1.hg:8080` |
| `HG_SERVER_DEPLOY_IN_K8S` | `server.deploy_in_k8s`; `true` makes the Server register `server.urls_to_pd` |

`HG_SERVER_DEPLOY_IN_K8S` accepts the boolean spellings HugeConfig accepts
(`true`/`false`, `yes`/`no`, `on`/`off`, `y`/`n`, `t`/`f`, any case). Any other
value, `1` and `0` included, stops the container before either conf file is
changed. Give each URL its own `http://` prefix; whitespace in the list is
removed. Unset variables leave the properties as they are.

## 6. Process Supervision & Health Checks

All four HugeGraph Docker images (PD, Store, Server, Server-hstore) include
native `HEALTHCHECK` instructions. `docker ps` shows real health status:

| Image | Health endpoint |
|---|---|
| `hugegraph/hugegraph` | `GET /versions` on port 8080 |
| `hugegraph/hugegraph-hstore` | `GET /versions` on port 8080 |
| `hugegraph/hugegraph-pd` | `GET /v1/health` on port 8620 |
| `hugegraph/hugegraph-store` | `GET /v1/health` on port 8520 |

The entrypoints supervise the Java process directly — when Java exits, the container exits. If started with a restart policy (the provided compose files use `restart: unless-stopped`), Docker will bring it back automatically. The old cron-based monitor (`-m true`) is for VM/bare-metal deployments only and is not used in Docker images.

`HG_SERVER_STARTUP_TIMEOUT_S` sets how long the Server entrypoint waits for that REST port before ending the container: whole seconds from 1 to 86400, 120 by default. Anything outside the range, an empty value included, stops the container at startup rather than falling back silently. The Compose topologies under `docker/` pass it through with an unset-only default, so `HG_SERVER_STARTUP_TIMEOUT_S=300 docker compose up -d` raises it without editing a Compose file.

<details>
<summary>Startup budget and health check budget are two clocks</summary>

Raise the startup budget on slow or contended hosts, and wherever an orchestrator already owns it through a probe of its own: a startup probe cannot extend a container that has already ended the JVM it was waiting for.

```bash
docker run -itd --name=graph -p 8080:8080 -e HG_SERVER_STARTUP_TIMEOUT_S=450 hugegraph/hugegraph:1.7.0
```

Raising it does not move the health check above. The images set `--interval=15s --start-period=90s --retries=3`, so a container given a longer startup budget is reported `unhealthy` around 135 seconds while the entrypoint is still legitimately waiting; raise it with `--health-start-period` on `docker run`. The Compose files replace those values with their own (`start_period: 60s`, `interval: 10s`, `retries: 30`, so roughly 360 seconds), and anything gated on `depends_on: condition: service_healthy`, Hubble included, waits on that budget rather than on this variable. Move the two together.

</details>
