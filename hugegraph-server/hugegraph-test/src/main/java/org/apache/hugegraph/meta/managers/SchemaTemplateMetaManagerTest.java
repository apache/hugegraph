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

package org.apache.hugegraph.meta.managers;

import java.text.SimpleDateFormat;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.meta.MetaDriver;
import org.apache.hugegraph.serializer.JsonSerializer;
import org.apache.hugegraph.space.SchemaTemplate;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.util.JsonUtil;
import org.junit.Test;
import org.mockito.Mockito;

public class SchemaTemplateMetaManagerTest {

    private static final String GRAPH_SPACE = "space";
    private static final String KEY_PREFIX = "HUGEGRAPH/cluster/GRAPHSPACE/space/SCHEMA_TEMPLATE/";
    private static final String LEGACY_FORMAT = "yyyy-MM-dd HH:mm:ss.SSS";

    private final Map<String, String> records = new ConcurrentHashMap<>();
    private final SchemaTemplateMetaManager manager = this.createManager();

    @Test
    public void testReadsLegacyDataAndPreservesDateFields() throws Exception {
        String create = "2024-02-30 07:08:09.123";
        String update = "2024-03-02 10:11:12.345";
        this.storeLegacyTemplate(create, update);

        SimpleDateFormat legacy = new SimpleDateFormat(LEGACY_FORMAT);
        SchemaTemplate template = this.manager.schemaTemplate(GRAPH_SPACE, "legacy");
        Assert.assertNotNull(template);
        Assert.assertEquals(legacy.parse(create), template.createTime());
        Assert.assertEquals(legacy.parse(update), template.updateTime());

        this.manager.updateSchemaTemplate(GRAPH_SPACE, template);
        Map<?, ?> stored = JsonUtil.fromJson(this.records.get(KEY_PREFIX + "legacy"), Map.class);
        Assert.assertEquals(legacy.format(template.createTime()), stored.get("create"));
        Assert.assertEquals(legacy.format(template.updateTime()), stored.get("update"));
        Assert.assertEquals(stored.get("create"), stored.get("create_time"));
        Assert.assertEquals(stored.get("update"), stored.get("update_time"));
        String response = JsonSerializer.instance().writeSchemaTemplate(template);
        Assert.assertEquals(stored, JsonUtil.fromJson(response, Map.class));
    }

    @Test
    public void testMalformedLegacyDateReturnsNull() {
        this.storeLegacyTemplate("2024-02-29 07:08:09.123", "invalid");
        Assert.assertNull(this.manager.schemaTemplate(GRAPH_SPACE, "legacy"));
    }

    @Test
    public void testReadsAndWritesWithReplacementFormatter() {
        SimpleDateFormat original = SchemaTemplate.FORMATTER;
        SimpleDateFormat replacement = new SimpleDateFormat("dd/MM/yyyy HH:mm:ss.SSS", Locale.US);
        replacement.setTimeZone(TimeZone.getTimeZone("GMT+05:30"));
        SchemaTemplate.FORMATTER = replacement;
        try {
            Date date = Date.from(Instant.parse("2024-03-02T10:11:12.345Z"));
            SchemaTemplate template = new SchemaTemplate("custom", "{}", date, "creator");
            this.manager.addSchemaTemplate(GRAPH_SPACE, template);
            Map<?, ?> stored = JsonUtil.fromJson(this.records.get(KEY_PREFIX + "custom"), Map.class);
            Assert.assertEquals("02/03/2024 15:41:12.345", stored.get("create"));
            SchemaTemplate restored = this.manager.schemaTemplate(GRAPH_SPACE, "custom");
            Assert.assertNotNull(restored);
            Assert.assertEquals(date, restored.createTime());
            Assert.assertEquals(date, restored.updateTime());
        } finally {
            SchemaTemplate.FORMATTER = original;
        }
    }

    @Test
    public void testConcurrentMetadataReadsAndWritesPreserveDates() throws Exception {
        int workers = 4;
        CyclicBarrier start = new CyclicBarrier(workers);
        ExecutorService executor = Executors.newFixedThreadPool(workers);
        List<Future<?>> futures = new ArrayList<>();
        long firstCreateDate = Instant.parse("2024-03-01T00:00:00.123Z").toEpochMilli();
        try {
            for (int i = 0; i < workers; i++) {
                String name = "parallel-" + i;
                Date create = new Date(firstCreateDate + TimeUnit.DAYS.toMillis(367L * i) + i);
                SchemaTemplate template = new SchemaTemplate(name, "{}", create, "creator");
                futures.add(executor.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    this.manager.addSchemaTemplate(GRAPH_SPACE, template);
                    for (int update = 1; update <= 150; update++) {
                        Date date = new Date(create.getTime() + update);
                        template.updateTime(date);
                        this.manager.updateSchemaTemplate(GRAPH_SPACE, template);
                        SchemaTemplate restored = this.manager.schemaTemplate(GRAPH_SPACE, name);
                        Assert.assertNotNull(restored);
                        Assert.assertEquals(create, restored.createTime());
                        Assert.assertEquals(date, restored.updateTime());
                    }
                    return null;
                }));
            }
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private void storeLegacyTemplate(String create, String update) {
        this.records.put(KEY_PREFIX + "legacy", JsonUtil.toJson(Map.of(
                "name", "legacy", "schema", "{}", "creator", "creator",
                "create", create, "update", update)));
    }

    private SchemaTemplateMetaManager createManager() {
        MetaDriver driver = Mockito.mock(MetaDriver.class);
        Mockito.when(driver.get(Mockito.anyString()))
               .thenAnswer(invocation -> this.records.get(invocation.getArgument(0)));
        Mockito.doAnswer(invocation -> {
            this.records.put(invocation.getArgument(0), invocation.getArgument(1));
            return null;
        }).when(driver).put(Mockito.anyString(), Mockito.anyString());
        return new SchemaTemplateMetaManager(driver, "cluster");
    }
}
