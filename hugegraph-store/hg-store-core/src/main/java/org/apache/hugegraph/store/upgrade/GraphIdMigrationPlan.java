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

import java.util.Set;

/**
 * One verified historical graph. An eligible partition has only 0xFFFE
 * rows and no mappings, occupied slots or allocator cursor, so the first
 * legal GraphID is always free. Never infer ownership from logical keys.
 */
record GraphIdMigrationPlan(String sourceDigest, String graph, Set<String> tables) {

    static final int LEGACY_ID = 0xFFFE;
    static final int TARGET_ID = 0;

    GraphIdMigrationPlan {
        if (sourceDigest == null || !sourceDigest.matches("[0-9a-f]{64}") ||
            graph == null || graph.isBlank() || tables.isEmpty() || tables.contains("default")) {
            throw new IllegalArgumentException("Expected one verified graph and its data tables");
        }
        tables = Set.copyOf(tables);
    }

    byte[] rewrite(String table, byte[] key) {
        if (!this.tables.contains(table) || key.length < 4 || key[0] != -1 || key[1] != -2) {
            throw new IllegalArgumentException("Unverified table or non-legacy key in " + table);
        }
        byte[] result = key.clone();
        result[0] = (byte) (TARGET_ID >>> 8);
        result[1] = (byte) TARGET_ID;
        return result;
    }
}
