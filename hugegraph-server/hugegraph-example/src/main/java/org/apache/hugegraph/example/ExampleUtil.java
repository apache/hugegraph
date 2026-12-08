/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hugegraph.example;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.UUID;
import java.util.concurrent.TimeoutException;

import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.backend.store.rocksdb.RocksDBOptions;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.dist.RegisterUtil;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.masterelection.GlobalMasterInfo;
import org.apache.hugegraph.perf.PerfUtil;
import org.apache.hugegraph.task.HugeTask;
import org.apache.hugegraph.task.TaskScheduler;

public class ExampleUtil {

    private static final String EXAMPLE_CONFIG = "/hugegraph-example.properties";
    private static final String EXAMPLE_STORE =
            "example_" + UUID.randomUUID().toString().replace("-", "");

    private static Path storageDirectory;

    private static boolean registered = false;

    public static synchronized void registerPlugins() {
        if (registered) {
            return;
        }
        registered = true;

        RegisterUtil.registerHBase();
        RegisterUtil.registerRocksDB();
    }

    public static HugeGraph loadGraph() {
        return loadGraph(true, false);
    }

    public static synchronized HugeGraph loadGraph(boolean needClear, boolean needProfile) {
        if (needProfile) {
            profile();
        }

        registerPlugins();

        URL resource = ExampleUtil.class.getResource(EXAMPLE_CONFIG);
        if (resource == null) {
            throw new HugeException("Missing example configuration: %s", EXAMPLE_CONFIG);
        }

        HugeConfig config = new HugeConfig(HugeFactory.getRemoteConfig(resource));
        if (storageDirectory == null) {
            try {
                storageDirectory = Files.createTempDirectory("hugegraph-example-").toAbsolutePath();
            } catch (IOException e) {
                throw new HugeException("Failed to create example data directory", e);
            }
        }

        config.setProperty(CoreOptions.STORE.name(), EXAMPLE_STORE);
        config.setProperty(RocksDBOptions.DATA_PATH.name(), storageDirectory.resolve("data").toString());
        config.setProperty(RocksDBOptions.WAL_PATH.name(), storageDirectory.resolve("wal").toString());
        HugeGraph graph = HugeFactory.open(config);

        if (needClear) {
            graph.clearBackend();
        }
        graph.initBackend();
        graph.serverStarted(GlobalMasterInfo.master("server1"));

        return graph;
    }

    public static void profile() {
        try {
            PerfUtil.instance().profilePackage("org.apache.hugegraph");
        } catch (Throwable e) {
            throw new RuntimeException(e);
        }
    }

    public static void waitAllTaskDone(HugeGraph graph) {
        TaskScheduler scheduler = graph.taskScheduler();
        Iterator<HugeTask<Object>> tasks = scheduler.tasks(null, -1L, null);
        while (tasks.hasNext()) {
            try {
                scheduler.waitUntilTaskCompleted(tasks.next().id(), 20L);
            } catch (TimeoutException e) {
                throw new HugeException("Failed to wait task done", e);
            }
        }
    }
}
