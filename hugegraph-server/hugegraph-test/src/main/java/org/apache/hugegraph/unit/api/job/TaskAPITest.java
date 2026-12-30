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

package org.apache.hugegraph.unit.api.job;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.api.job.TaskAPI;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.config.ServerOptions;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.task.TaskResultSnapshot;
import org.apache.hugegraph.task.TaskScheduler;
import org.apache.hugegraph.task.TaskStatus;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.util.JsonUtil;
import org.apache.hugegraph.util.StringEncoding;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.StreamingOutput;

public class TaskAPITest {

    private GraphManager manager;
    private TaskScheduler scheduler;
    private TaskAPI api;

    @Before
    public void setup() {
        this.manager = Mockito.mock(GraphManager.class);
        HugeGraph graph = Mockito.mock(HugeGraph.class);
        this.scheduler = Mockito.mock(TaskScheduler.class);
        Mockito.when(this.manager.graph("DEFAULT", "hugegraph")).thenReturn(graph);
        Mockito.when(graph.taskScheduler()).thenReturn(this.scheduler);
        Mockito.when(this.scheduler.tasks(Mockito.any(TaskStatus.class), Mockito.eq(100L),
                                          Mockito.isNull(), Mockito.eq(false)))
               .thenAnswer(invocation -> Collections.emptyIterator());
        this.api = new TaskAPI();
    }

    @Test
    public void testListParsesStatusAcrossLocales() {
        Map<String, TaskStatus> dottedStatuses = Map.of(
                "scheduling", TaskStatus.SCHEDULING,
                "restoring", TaskStatus.RESTORING,
                "running", TaskStatus.RUNNING,
                "cancelling", TaskStatus.CANCELLING,
                "failed", TaskStatus.FAILED,
                "hanging", TaskStatus.HANGING,
                "deleting", TaskStatus.DELETING
        );

        assertAcrossLocales(() -> {
            for (Map.Entry<String, TaskStatus> entry : dottedStatuses.entrySet()) {
                Mockito.clearInvocations(this.scheduler);
                Map<String, Object> response = this.api.list(
                        this.manager, "DEFAULT", "hugegraph", entry.getKey(),
                        Collections.emptyList(), 100L, null);
                Assert.assertEquals(Collections.emptyList(), response.get("tasks"));
                Mockito.verify(this.scheduler).tasks(entry.getValue(), 100L, null, false);
            }
        });
    }

    @Test
    public void testListRejectsInvalidStatusAcrossLocales() {
        assertAcrossLocales(() -> {
            Assert.assertThrows(IllegalArgumentException.class, () -> {
                this.api.list(this.manager, "DEFAULT", "hugegraph", "invalid",
                              Collections.emptyList(), 100L, null);
            }, e -> {
                Assert.assertContains("Status value must be in", e.getMessage());
            });
        });
    }

    @Test
    public void testShortFinalArrayPageWithinOffsetLimit() throws IOException {
        HugeConfig config = this.resultConfig("[1,2,3]", 3L);
        Map<?, ?> first = this.page(config, 2, null);
        Assert.assertEquals(List.of(1, 2), first.get("items"));
        Assert.assertNotNull(first.get("page"));

        Map<?, ?> last = this.page(config, null, (String) first.get("page"));
        Assert.assertEquals(List.of(3), last.get("items"));
        Assert.assertNull(last.get("page"));
    }

    @Test
    public void testFinalObjectPageAtMaximumOffset() throws IOException {
        HugeConfig config = this.resultConfig("{\"a\":1,\"b\":2,\"c\":3}", 2L);
        Map<?, ?> first = this.page(config, 2, null);
        Assert.assertNotNull(first.get("page"));
        Map<?, ?> last = this.page(config, null, (String) first.get("page"));

        Assert.assertEquals(List.of(Map.of("key", "c", "value", 3)), last.get("items"));
        Assert.assertNull(last.get("page"));
    }

    @Test
    public void testOffsetLimitChecksActualContinuationBeforeCommit() throws IOException {
        HugeConfig config = this.resultConfig("[1,2,3]", 1L);
        WebApplicationException failure = Assert.assertThrows(WebApplicationException.class, () ->
                this.api.getResult(this.manager, config, null, "DEFAULT", "hugegraph", 1L, 2, null));
        Assert.assertEquals(413, failure.getResponse().getStatus());

        // No continuation is needed. A large limit alone is not an offset.
        Map<?, ?> last = this.page(config, 10, null);
        Assert.assertEquals(List.of(1, 2, 3), last.get("items"));
        Assert.assertNull(last.get("page"));
    }

    @Test
    public void testContinuationRejectedAfterOffsetLimitReduced() throws IOException {
        HugeConfig config = this.resultConfig("[1,2,3]", 3L);
        String token = (String) this.page(config, 2, null).get("page");
        Assert.assertNotNull(token);
        config.setProperty(ServerOptions.TASK_RESULT_PAGE_OFFSET_MAX.name(), 1L);
        WebApplicationException failure = Assert.assertThrows(WebApplicationException.class, () ->
                this.api.getResult(this.manager, config, null, "DEFAULT", "hugegraph", 1L, null, token));
        Assert.assertEquals(413, failure.getResponse().getStatus());
        Mockito.verify(this.scheduler, Mockito.times(1)).taskResultSnapshot(IdGenerator.of(1L));
    }

    private HugeConfig resultConfig(String json, long maxOffset) {
        HugeConfig config = new HugeConfig(Map.of(ServerOptions.TASK_RESULT_PAGE_OFFSET_MAX.name(), maxOffset,
                                                    ServerOptions.TASK_RESULT_ACTIVE_STREAMS_MAX.name(), 1));
        Mockito.when(this.manager.graph("DEFAULT", "hugegraph").configuration()).thenReturn(config);
        Mockito.when(this.scheduler.taskResultSnapshot(IdGenerator.of(1L)))
               .thenReturn(new TaskResultSnapshot(IdGenerator.of(1L), TaskStatus.SUCCESS,
                                                  StringEncoding.compress(json)));
        return config;
    }

    private Map<?, ?> page(HugeConfig config, Integer limit, String token) throws IOException {
        try (Response response = this.api.getResult(this.manager, config, null, "DEFAULT", "hugegraph",
                                                    1L, limit, token)) {
            Assert.assertEquals(200, response.getStatus());
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            ((StreamingOutput) response.getEntity()).write(output);
            return JsonUtil.fromJson(output.toString(StandardCharsets.UTF_8), Map.class);
        }
    }

    private static void assertAcrossLocales(Runnable assertions) {
        Locale original = Locale.getDefault();
        Locale display = Locale.getDefault(Locale.Category.DISPLAY);
        Locale format = Locale.getDefault(Locale.Category.FORMAT);
        try {
            Locale.setDefault(Locale.ROOT);
            assertions.run();
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            assertions.run();
        } finally {
            Locale.setDefault(original);
            Locale.setDefault(Locale.Category.DISPLAY, display);
            Locale.setDefault(Locale.Category.FORMAT, format);
        }
    }
}
