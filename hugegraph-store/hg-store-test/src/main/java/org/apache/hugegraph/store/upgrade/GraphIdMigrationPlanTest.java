/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hugegraph.store.upgrade;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertThrows;

import java.util.Random;
import java.util.Set;

import org.junit.Test;

public class GraphIdMigrationPlanTest {

    private static final String DIGEST = "0".repeat(64);
    private static final String GRAPH = "DEFAULT/business/g";
    private static final Set<String> TABLES = Set.of("g+v");

    @Test
    public void rejectInvalidOwnerOrTableSet() {
        assertThrows(IllegalArgumentException.class, () -> new GraphIdMigrationPlan("bad", GRAPH, TABLES));
        assertThrows(IllegalArgumentException.class, () -> new GraphIdMigrationPlan(DIGEST, "", TABLES));
        assertThrows(IllegalArgumentException.class, () -> new GraphIdMigrationPlan(DIGEST, GRAPH, Set.of()));
        assertThrows(IllegalArgumentException.class,
                     () -> new GraphIdMigrationPlan(DIGEST, GRAPH, Set.of("default")));
    }

    @Test
    public void refuseUnknownTablesAndNonLegacyKeys() {
        GraphIdMigrationPlan plan = new GraphIdMigrationPlan(DIGEST, GRAPH, TABLES);
        byte[] legacy = {-1, -2, 1, 8, 0, 9};
        assertThrows(IllegalArgumentException.class, () -> plan.rewrite("default", legacy));
        assertThrows(IllegalArgumentException.class, () -> plan.rewrite("unknown", legacy));
        assertThrows(IllegalArgumentException.class, () -> plan.rewrite("g+v", new byte[]{-1, -2, 3}));
        assertThrows(IllegalArgumentException.class, () -> plan.rewrite("g+v", new byte[]{0, 1, 0, 0}));
        assertThrows(IllegalArgumentException.class, () -> plan.rewrite("g+v", new byte[]{-1, -1, 0, 0}));
    }

    @Test
    public void replaceOnlyThePrefixAndLeaveTheSourceUntouched() {
        GraphIdMigrationPlan plan = new GraphIdMigrationPlan(DIGEST, GRAPH, TABLES);
        Random random = new Random(3224L);
        for (int i = 0; i < 10000; i++) {
            byte[] key = new byte[4 + random.nextInt(100)];
            random.nextBytes(key);
            key[0] = -1;
            key[1] = -2;
            byte[] original = key.clone();
            byte[] expected = key.clone();
            expected[0] = 0;
            expected[1] = 0;
            assertArrayEquals(expected, plan.rewrite("g+v", key));
            assertArrayEquals(original, key);
        }
    }
}
