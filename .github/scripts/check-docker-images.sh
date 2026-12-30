#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

set -euo pipefail
: "${IMAGE_TAG:?set the unique CI image tag}"
for pair in \
    hugegraph-pd/Dockerfile=hugegraph/pd \
    hugegraph-store/Dockerfile=hugegraph/store \
    hugegraph-server/Dockerfile=hugegraph/hugegraph \
    hugegraph-server/Dockerfile-hstore=hugegraph/server; do
    (
        dockerfile="${pair%%=*}"
        IMAGE_ID=$(docker image inspect --format '{{.Id}}' "${pair#*=}:${IMAGE_TAG}")
        echo "Checking ${pair#*=}:${IMAGE_TAG} ($IMAGE_ID)"
        HC=$(docker image inspect --format '{{json .Config.Healthcheck}}' "$IMAGE_ID")
        [[ "$HC" != null ]] || { echo "Missing HEALTHCHECK: $dockerfile"; exit 1; }

        # The images must run as the fixed non-root user and own the directories
        # the start scripts and default volumes write to.
        case "$dockerfile" in
            hugegraph-pd/*) OWNED_DIRS=". logs pd_data" ;;
            hugegraph-store/*) OWNED_DIRS=". logs storage" ;;
            hugegraph-server/*) OWNED_DIRS=". logs rocksdb-data" ;;
        esac
        IMAGE_USER=$(docker image inspect --format '{{.Config.User}}' "$IMAGE_ID")
        RUNTIME_IDS=$(docker run --rm --pull never --entrypoint sh "$IMAGE_ID" -c \
            'echo "$(id -u):$(id -g)" $(stat -c %u:%g "$@")' owners $OWNED_DIRS)
        EXPECTED_IDS="10001:10001$(printf ' 10001:10001%.0s' $OWNED_DIRS)"
        [[ "$IMAGE_USER" == 10001:10001 && "$RUNTIME_IDS" == "$EXPECTED_IDS" ]] || {
            echo "ERROR: $dockerfile runs as '$IMAGE_USER' ($RUNTIME_IDS); expected 10001:10001 owning $OWNED_DIRS"
            exit 1
        }

        if [[ "$dockerfile" == hugegraph-server/* ]]; then
            (
                volume=$(docker volume create)
                trap 'docker volume rm "$volume" >/dev/null' EXIT
                # A new named volume must inherit writable ownership, including
                # when the HStore image is explicitly used with local RocksDB.
                docker run --rm --pull never --entrypoint sh \
                    -v "$volume:/hugegraph-server/rocksdb-data" "$IMAGE_ID" -ec '
                        test "$(stat -c %u:%g rocksdb-data)" = 10001:10001
                        touch rocksdb-data/ownership-probe
                    '
            )
        fi

        # Helm reuses these images for tool containers instead of pulling curlimages/curl.
        # Check the same non-root/read-only tool environment as the Server test hook.
        if [[ "$dockerfile" == hugegraph-store/* || "$dockerfile" == hugegraph-server/* ]]; then
            HELM_TOOLS=(curl tr date sleep)
            if [[ "$dockerfile" == hugegraph-server/* ]]; then
                HELM_TOOLS+=(getent base64 awk grep sort tail)
            fi
            docker run --rm --pull never --read-only --user 100:101 --entrypoint sh "$IMAGE_ID" -c '
                for tool in "$@"; do
                    command -v "$tool" >/dev/null || {
                        echo "Missing Helm tool: $tool" >&2
                        exit 1
                    }
                    case "$tool" in
                        getent) getent ahosts localhost >/dev/null ;;
                        base64) test "$(printf Helm | base64 | tr -d "\n")" = SGVsbQ== ;;
                    esac
                done
                curl --version >/dev/null
            ' helm-tools "${HELM_TOOLS[@]}"
        fi

        # Store must find jemalloc in the image: the HA network has no internet access.
        # The launcher is replaced by a check of the libraries loaded behind the entrypoint.
        if [[ "$dockerfile" == hugegraph-store/* ]]; then
            docker run --rm --pull never --network none --entrypoint bash \
                -e HG_STORE_PD_ADDRESS=pd:8686 -e HG_STORE_GRPC_HOST=store \
                -e HG_STORE_RAFT_ADDRESS=store:8510 "$IMAGE_ID" -c '
                    set -e
                    echo "grep -q /libjemalloc.so.2 /proc/self/maps" > bin/start-hugegraph-store.sh
                    ./docker-entrypoint.sh
                ' || { echo "ERROR: Store does not preload jemalloc in $dockerfile"; exit 1; }
        fi

        JAVA_VERSION=$(docker run --rm --pull never --entrypoint java "$IMAGE_ID" -version 2>&1)
        echo "$JAVA_VERSION"
        grep -Eq 'version "17\.' <<< "$JAVA_VERSION" || {
            echo "ERROR: expected a Java 17 runtime in $dockerfile"
            exit 1
        }

        if [[ "$dockerfile" == hugegraph-server/* ]]; then
            STATE=$(docker run --rm --pull never "$IMAGE_ID" bash -c \
                'source /hugegraph-server/bin/util.sh && port_listen_state 8080')
            echo "port_listen_state 8080 -> $STATE"
            # Require a usable answer from the socket-table tool in the image.
            [[ "$STATE" == "free" || "$STATE" == "busy" ]] || {
                echo "ERROR: no usable socket-table tool (ss/netstat) in $dockerfile"
                exit 1
            }

            # Test both a replaceable graph and a real, writable file mount.
            # The container changes the file's owner. Keep its parent runner-owned
            # so that cleanup also works under a sticky /tmp.
            MOUNT_DIR=$(mktemp -d)
            trap 'rm -rf "$MOUNT_DIR"' EXIT
            GRAPH_FILE="$MOUNT_DIR/hugegraph.properties"
            touch "$GRAPH_FILE"
            for layout in directory file; do
                mounts=()
                if [[ "$layout" == file ]]; then
                    mounts+=(--mount "type=bind,src=$GRAPH_FILE,dst=/hugegraph-server/conf/graphs/hugegraph.properties")
                fi
                docker run --rm --pull never --tty --user 0 "${mounts[@]}" --entrypoint bash "$IMAGE_ID" -ec '
                    [[ -t 0 ]]
                    rest=conf/rest-server.properties
                    graph=conf/graphs/hugegraph.properties
                    # Stop at init-store, after config writes and before starting the JVM.
                    mkdir -p docker
                    touch docker/init_complete
                    printf "#!/bin/bash\nexit 42\n" > bin/init-store.sh
                    export HG_SERVER_AUTH_TOKEN_SECRET=12345678901234567890123456789012
                    run_entrypoint() {
                        local status=0
                        timeout -k 5s 15s setpriv --reuid=10001 --regid=10001 --clear-groups \
                            ./docker-entrypoint.sh || status=$?
                        [[ "$status" == "$1" ]] || { echo "Expected $1, got $status"; exit 1; }
                    }

                    # Non-replaceable, group-writable files require explicit consent.
                    if [[ "$1" == file ]]; then
                        printf "backend=rocksdb\n" > "$graph"
                    fi
                    cp "$graph" docker/expected-graph
                    chown 0:10001 "$graph"
                    chmod 0660 "$graph"
                    chmod 0555 conf/graphs
                    chmod 0640 "$rest"
                    cp "$rest" docker/expected
                    run_entrypoint 1
                    chmod 0666 "$graph"
                    HG_SERVER_PRESERVE_CONFIG_GROUP=true run_entrypoint 1
                    chmod 0660 "$graph"
                    cmp "$rest" docker/expected
                    cmp "$graph" docker/expected-graph
                    [[ "$(stat -c %a "$rest")" == 640 ]]
                    HG_SERVER_PRESERVE_CONFIG_GROUP=true run_entrypoint 42
                    [[ "$(stat -c %u:%g:%a "$graph")" == 0:10001:660 ]]
                    grep -Fxq "auth.token_secret=$HG_SERVER_AUTH_TOKEN_SECRET" "$graph"

                    # No TTY prompt for a different owner. A file mount must keep its inode.
                    chmod 0755 conf/graphs
                    chown 0:0 "$rest" "$graph"
                    if [[ "$1" == file ]]; then
                        chown 10001:10001 "$graph"
                    fi
                    chmod 0644 "$rest" "$graph"
                    export HG_SERVER_AUTH_TOKEN_SECRET=abcdefghijklmnopqrstuvwxyz123456
                    run_entrypoint 42
                    for file in "$rest" "$graph"; do
                        [[ "$(stat -c %u:%a "$file")" == 10001:600 ]]
                        grep -Fxq "auth.token_secret=$HG_SERVER_AUTH_TOKEN_SECRET" "$file"
                    done
                    [[ -z "$(find conf /tmp -name ".hg-config.*" -print)" ]]
                ' test "$layout"
            done
            rm -rf "$MOUNT_DIR"
            trap - EXIT
        fi

        if [[ "$dockerfile" == hugegraph-server/* ]]; then
            CHECK_DIR=$(mktemp -d)
            trap 'rm -rf "$CHECK_DIR"' EXIT
            # The image user cannot write the runner-owned temp dir, so copy
            # the jars out as the runner's own uid.
            docker run --rm --pull never --user "$(id -u):$(id -g)" --entrypoint bash \
                -v "$CHECK_DIR:/check" "$IMAGE_ID" -c \
                'cp /hugegraph-server/lib/hugegraph-api-*.jar \
                    /hugegraph-server/lib/hugegraph-common-*.jar /check/'

            API_JAR=$(find "$CHECK_DIR" -name 'hugegraph-api-*.jar' -print -quit)
            COMMON_JAR=$(find "$CHECK_DIR" -name 'hugegraph-common-*.jar' -print -quit)
            EXPECTED_MANIFEST=$(sed -n \
                's|.*<Implementation-Version>\([^<]*\)</Implementation-Version>.*|\1|p' \
                hugegraph-server/hugegraph-api/pom.xml)
            ACTUAL_MANIFEST=$(unzip -p "$API_JAR" META-INF/MANIFEST.MF |
                sed -n 's/^Implementation-Version: *//p' | tr -d '\r')
            EXPECTED_PROPERTY=$(sed -n 's/^ApiVersion=//p' \
                hugegraph-commons/hugegraph-common/src/main/resources/version.properties)
            ACTUAL_PROPERTY=$(unzip -p "$COMMON_JAR" version.properties |
                sed -n 's/^ApiVersion=//p' | tr -d '\r')

            [[ "$ACTUAL_MANIFEST" == "$EXPECTED_MANIFEST" ]] || {
                echo "ERROR: API manifest is $ACTUAL_MANIFEST; expected $EXPECTED_MANIFEST"
                exit 1
            }
            [[ "$ACTUAL_PROPERTY" == "$EXPECTED_PROPERTY" ]] || {
                echo "ERROR: API property is $ACTUAL_PROPERTY; expected $EXPECTED_PROPERTY"
                exit 1
            }
        fi
    )
done
