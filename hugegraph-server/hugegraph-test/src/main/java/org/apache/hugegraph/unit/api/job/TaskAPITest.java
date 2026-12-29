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

import java.util.Collections;
import java.util.Locale;
import java.util.Map;

import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.api.job.TaskAPI;
import org.apache.hugegraph.core.GraphManager;
import org.apache.hugegraph.task.TaskScheduler;
import org.apache.hugegraph.task.TaskStatus;
import org.apache.hugegraph.testutil.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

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
