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

package org.apache.hugegraph.store.node;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.Supplier;

import org.apache.hugegraph.config.ConfigException;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.config.OptionSpace;
import org.apache.hugegraph.rocksdb.access.RocksDBOptions;
import org.apache.hugegraph.store.options.JobOptions;
import org.apache.hugegraph.store.util.ExecutorUtil;
import org.junit.Test;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.support.PropertySourcesPlaceholderConfigurer;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;

/**
 * AppConfig tuning defaults and overrides.
 */
public class AppConfigTuningTest {

    private static final long MIB = 1024L * 1024L;
    private static final String UNINTERRUPTIBLE_POOL = "job.uninterruptibleThreadPool.";

    @Test
    public void testDisruptorBufferSizeIsNeverZero() {
        assertEquals(32, AppConfig.disruptorBufferSize(512 * MIB));
        assertEquals(32, AppConfig.disruptorBufferSize(1_000_000_000L));
        assertEquals(1024, AppConfig.disruptorBufferSize(32_000_000_000L));
    }

    @Test
    public void testDerivedWriteBufferSizePassesRocksdbValidation() {
        // The 4 GiB container from apache/hugegraph#3254 auto-sizes to 512 MiB, whose
        // thousandth is under the 1 MiB rocksdb.write_buffer_size minimum
        long budget = 512 * MIB;
        assertEquals(MIB, AppConfig.writeBufferSize(budget));
        assertEquals(MIB, AppConfig.writeBufferSize(MIB));
        assertEquals(32_000_000L, AppConfig.writeBufferSize(32_000_000_000L));

        // The same validation BusinessHandlerImpl.initRocksdb() runs at Store startup
        OptionSpace.register("rocksdb", RocksDBOptions.class.getName());
        RocksDBOptions.instance();
        HugeConfig config = new HugeConfig(rocksdbConfig(budget,
                                                         AppConfig.writeBufferSize(budget)));
        assertEquals(MIB, (long) config.get(RocksDBOptions.MEMTABLE_SIZE));
        try {
            new HugeConfig(rocksdbConfig(budget, budget / 1000));
            fail("accepted a write buffer under 1 MiB");
        } catch (ConfigException e) {
            assertTrue(e.getMessage().contains("write_buffer_size"));
        }
    }

    @Test
    public void testRaftConnectTimeoutCanBeRestored() {
        String address = "127.0.0.1:8510";
        assertEquals(500, raftConnectTimeout(Map.of("raft.address", address)));
        assertEquals(1000, raftConnectTimeout(Map.of("raft.address", address,
                                                     "raft.rpc-connect-timeout", "1000")));
    }

    @Test
    public void testNonPositiveRaftConnectTimeoutStopsStartup() {
        for (String value : new String[]{"0", "-1"}) {
            BeanCreationException error = assertThrows(
                    BeanCreationException.class,
                    () -> raftConnectTimeout(Map.of("raft.address", "127.0.0.1:8510",
                                                    "raft.rpc-connect-timeout", value)));
            assertTrue(error.getMessage().contains("raft.rpc-connect-timeout=" + value));
        }
    }

    @Test
    public void testConfiguredUninterruptibleJobPoolSizesAreUsed() {
        int cpus = Runtime.getRuntime().availableProcessors();
        AppConfig config = appConfigWithJobProperties(Map.of(
                UNINTERRUPTIBLE_POOL + "core", Integer.toString(cpus + 1),
                UNINTERRUPTIBLE_POOL + "max", Integer.toString(cpus * 4 + 1),
                UNINTERRUPTIBLE_POOL + "queue", "123"));
        JobOptions options = config.getJobOptions();

        assertEquals(cpus + 1, options.getUninterruptibleCore());
        assertEquals(cpus * 4 + 1, options.getUninterruptibleMax());
        assertEquals(123, options.getUninterruptibleQueueSize());
    }

    @Test
    public void testUnspecifiedUninterruptibleJobPoolSizesUseCpuDefaults() {
        AppConfig config = appConfigWithJobProperties(Map.of());
        assertEquals(0, config.getJobConfig().getUninterruptibleCore());
        assertEquals(0, config.getJobConfig().getUninterruptibleMax());

        JobOptions options = config.getJobOptions();
        int cpus = Runtime.getRuntime().availableProcessors();
        assertEquals(cpus, options.getUninterruptibleCore());
        assertEquals(cpus * 4, options.getUninterruptibleMax());
        assertEquals(Integer.MAX_VALUE, options.getUninterruptibleQueueSize());
    }

    @Test
    public void testZeroUninterruptibleJobPoolSizesUseCpuDefaults() {
        AppConfig config = appConfigWithJobProperties(Map.of(
                UNINTERRUPTIBLE_POOL + "core", "0", UNINTERRUPTIBLE_POOL + "max", "0"));
        JobOptions options = config.getJobOptions();

        int cpus = Runtime.getRuntime().availableProcessors();
        assertEquals(cpus, options.getUninterruptibleCore());
        assertEquals(cpus * 4, options.getUninterruptibleMax());
    }

    @Test
    public void testConfiguredMaximumCapsAutomaticCoreSize() {
        int cpus = Runtime.getRuntime().availableProcessors();
        int max = Math.max(1, cpus / 2);
        AppConfig config = appConfigWithJobProperties(Map.of(UNINTERRUPTIBLE_POOL + "max",
                                                             Integer.toString(max)));
        assertUninterruptiblePoolSizes("max-only", config, max, max);

        AppConfig aboveCpu = appConfigWithJobProperties(Map.of(
                UNINTERRUPTIBLE_POOL + "core", "0",
                UNINTERRUPTIBLE_POOL + "max", Integer.toString(cpus + 1)));
        assertUninterruptiblePoolSizes("max-above-cpu", aboveCpu, cpus, cpus + 1);
    }

    @Test
    public void testConfiguredCoreSizeRaisesAutomaticMaximum() {
        int cpus = Runtime.getRuntime().availableProcessors();
        int core = cpus * 4 + 1;
        AppConfig config = appConfigWithJobProperties(Map.of(UNINTERRUPTIBLE_POOL + "core",
                                                             Integer.toString(core)));
        assertUninterruptiblePoolSizes("core-only", config, core, core);

        AppConfig belowCpuMaximum = appConfigWithJobProperties(Map.of(
                UNINTERRUPTIBLE_POOL + "core", Integer.toString(cpus + 1),
                UNINTERRUPTIBLE_POOL + "max", "0"));
        assertUninterruptiblePoolSizes("core-below-cpu-maximum", belowCpuMaximum, cpus + 1,
                                       cpus * 4);
    }

    @Test
    public void testConflictingUninterruptibleJobPoolSizesReportBothSettings() {
        AppConfig config = appConfigWithJobProperties(Map.of(
                UNINTERRUPTIBLE_POOL + "core", "3", UNINTERRUPTIBLE_POOL + "max", "2"));
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                                                      config::getJobOptions);
        assertTrue(error.getMessage().contains(UNINTERRUPTIBLE_POOL + "core=3"));
        assertTrue(error.getMessage().contains(UNINTERRUPTIBLE_POOL + "max=2"));
    }

    @Test
    public void testNegativeUninterruptibleJobPoolSizesReportEachSetting() {
        for (String setting : new String[]{"core", "max"}) {
            String key = UNINTERRUPTIBLE_POOL + setting;
            AppConfig config = appConfigWithJobProperties(Map.of(key, "-1"));
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                                                          config::getJobOptions);
            assertTrue(error.getMessage().contains(key + "=-1"));
        }
    }

    private static void assertUninterruptiblePoolSizes(String name, AppConfig config,
                                                       int core, int max) {
        String poolName = AppConfigTuningTest.class.getSimpleName() + "-" + name;
        JobOptions options = config.getJobOptions();
        ThreadPoolExecutor pool = ExecutorUtil.createExecutor(poolName,
                                                              options.getUninterruptibleCore(),
                                                              options.getUninterruptibleMax(),
                                                              options.getUninterruptibleQueueSize(),
                                                              false);
        try {
            assertEquals(core, pool.getCorePoolSize());
            assertEquals(max, pool.getMaximumPoolSize());
        } finally {
            ExecutorUtil.shutdown(poolName, true);
        }
    }

    private static AppConfig appConfigWithJobProperties(Map<String, Object> properties) {
        AppConfig config = new AppConfig();
        config.setJobConfig(bean(AppConfig.JobConfig.class, () -> config.new JobConfig(),
                                 properties));
        return config;
    }

    private static int raftConnectTimeout(Map<String, Object> properties) {
        AppConfig config = new AppConfig();
        return bean(AppConfig.Raft.class, () -> config.new Raft(), properties)
                .getRpcConnectTimeout();
    }

    private static <T> T bean(Class<T> type, Supplier<T> supplier,
                              Map<String, Object> properties) {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            MutablePropertySources sources = context.getEnvironment().getPropertySources();
            sources.remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
            sources.remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
            sources.addFirst(new MapPropertySource("testProperties", properties));
            context.registerBean(PropertySourcesPlaceholderConfigurer.class);
            context.registerBean(type, supplier);
            context.refresh();
            return context.getBean(type);
        }
    }

    private static Map<String, Object> rocksdbConfig(long totalMemory, long writeBufferSize) {
        Map<String, Object> config = new HashMap<>();
        config.put("rocksdb.total_memory_size", String.valueOf(totalMemory));
        config.put("rocksdb.write_buffer_size", String.valueOf(writeBufferSize));
        return config;
    }
}
