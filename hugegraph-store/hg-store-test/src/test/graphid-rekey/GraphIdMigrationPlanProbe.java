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

import java.util.Arrays;
import java.util.Random;
import java.util.Set;

public class GraphIdMigrationPlanProbe {

    private static int assertions;

    private static void require(boolean result) {
        assertions++;
        if (!result) {
            throw new AssertionError("Assertion " + assertions);
        }
    }

    private static void refused(Runnable operation) {
        assertions++;
        try {
            operation.run();
        } catch (IllegalArgumentException expected) {
            return;
        }
        throw new AssertionError("Expected refusal " + assertions);
    }

    public static void main(String[] args) {
        String digest = "0".repeat(64);
        String graph = "DEFAULT/business/g";
        Set<String> tables = Set.of("g+v");
        GraphIdMigrationPlan plan = new GraphIdMigrationPlan(digest, graph, tables);
        byte[] legacy = {-1, -2, 1, 8, 0, 9};
        refused(() -> new GraphIdMigrationPlan("bad", graph, tables));
        refused(() -> new GraphIdMigrationPlan(digest, "", tables));
        refused(() -> new GraphIdMigrationPlan(digest, graph, Set.of()));
        refused(() -> new GraphIdMigrationPlan(digest, graph, Set.of("default")));
        refused(() -> plan.rewrite("default", legacy));
        refused(() -> plan.rewrite("unknown", legacy));
        refused(() -> plan.rewrite("g+v", new byte[]{-1, -2, 3}));
        refused(() -> plan.rewrite("g+v", new byte[]{0, 1, 0, 0}));
        refused(() -> plan.rewrite("g+v", new byte[]{-1, -1, 0, 0}));

        Random random = new Random(3224L);
        for (int n = 0; n < 10000; n++) {
            byte[] key = new byte[4 + random.nextInt(100)];
            random.nextBytes(key);
            key[0] = -1;
            key[1] = -2;
            byte[] result = plan.rewrite("g+v", key);
            require(key[0] == -1 && key[1] == -2);
            require(result[0] == 0 && result[1] == 0);
            require(Arrays.equals(Arrays.copyOfRange(key, 2, key.length),
                                  Arrays.copyOfRange(result, 2, result.length)));
        }
        System.out.printf("PASS: %d planner assertions, including 10000 randomized keys. JVM=%s%n",
                          assertions, System.getProperty("java.version"));
    }
}
