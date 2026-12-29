# Docker data migration

This guide covers Docker-specific data preservation when moving an existing HugeGraph
deployment to the current Compose files. It explains anonymous volumes, containers
started with `--rm`, and copying Standalone RocksDB data into a named volume.

For HStore PD / Store GraphID compatibility and upgrade procedures, follow the
upgrade guidance in the main [Docker README](README.md#data-persistence).

## Preserve data from containers without explicit volumes

The Compose files of 1.7.0, and a plain `docker run`, mount no data volume. Their
data is stored in anonymous volumes attached to the old containers. If you run
`down` and then `up` with the current files, the new deployment starts with
different volumes. The old data is not deleted, but the new deployment no longer
uses it.

**Do not stop a container started with `--rm`**: Docker deletes its anonymous
volumes when the container stops. Create a stopped helper container to retain the
volumes, then stop the old container. Never start the helper:

```bash
docker create --name hugegraph-old --entrypoint true --volumes-from <old-container> <new-image> &&
docker stop <old-container>
```

Use `hugegraph-old` as the old container in the copy procedure below.

Stop all other old containers with `docker compose ... stop` or `docker stop`.
Before removing any container, record its volumes:

```bash
docker inspect -f '{{range .Mounts}}{{.Type}} {{.Name}} {{.Destination}}{{println}}{{end}}' <old-container>
```

Keep these volumes until the new deployment has been verified. Do not run
`docker compose down -v` or `docker volume prune` before then.

## Standalone RocksDB: copy data into the new volume

This procedure is for `docker-compose.yml` with the default paths, where all
RocksDB files are in `/hugegraph-server/rocksdb-data`. If you changed
`rocksdb.data_path`, `rocksdb.wal_path` or `rocksdb.data_disks`, this procedure
does not copy all data. It also does not copy configuration files, including
per-graph files under `conf/graphs`.

Stop all writes. If the old container was started with `--rm`, follow
[Preserve data from containers without explicit volumes](#preserve-data-from-containers-without-explicit-volumes)
first, leave the helper stopped, and set `OLD=hugegraph-old`.

Run this from the `docker/` directory **before the first start of the new
deployment**. If you use `-p` or additional `-f` files, add the same options to
the `docker compose` command below.

```bash
OLD=<old-container>
IMAGE=<new-image>
NEW=$(docker compose -f docker-compose.yml config | sed -n '/^  server-data:$/{n;s/^ *name: //p;}')

echo "Copy from container '${OLD}' to volume '${NEW}'"
if [ "$(docker inspect -f '{{.HostConfig.AutoRemove}}' "${OLD}")" != "false" ]; then
  echo "Nothing copied: container is missing or was started with --rm; use the helper container"
elif ! docker stop "${OLD}" || [ -n "$(docker ps -q $(docker inspect -f \
    '{{range .Mounts}}{{if .Name}}--filter volume={{.Name}} {{end}}{{end}}' "${OLD}"))" ]; then
  echo "Nothing copied: the old container or another container using its data is still running"
elif [ -z "${NEW}" ] || [ -n "$(docker ps -aq --filter "volume=${NEW}")" ]; then
  echo "Nothing copied: the target volume has no name or is already attached to a container"
else
  docker run --rm -u 0 --entrypoint sh \
    --volumes-from "${OLD}:ro" -v "${NEW}:/new" "${IMAGE}" -c '
      old=/hugegraph-server/rocksdb-data
      [ -n "$(ls -A "$old")" ] || { echo "Nothing copied: no data in $old"; exit 1; }
      [ -z "$(ls -A /new)" ] || { echo "Nothing copied: target volume is not empty"; exit 1; }
      cp -a "$old/." /new/ && chown -R 10001:10001 /new && echo "Copied" ||
        { echo "Copy failed; do not use the new volume"; exit 1; }'
fi
```

The old data is mounted read-only. Only the final `Copied` message confirms
that the copy completed. A failed copy or a non-empty target volume is not
overwritten. Remove a failed target volume only after confirming it contains
nothing you need, then retry:

```bash
docker compose -f docker-compose.yml down &&
docker volume rm <new-volume>
```

After `Copied`, start the new deployment. Compose may warn that the volume was
not created by Compose; it can still use it. Verify each graph's schema, vertex
and edge counts, and an index query before allowing writes again. Keep the old
container and its volumes until verification is complete.
