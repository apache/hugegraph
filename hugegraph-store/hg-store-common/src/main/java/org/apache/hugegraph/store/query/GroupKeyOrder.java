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

package org.apache.hugegraph.store.query;

import java.util.ArrayList;
import java.util.List;

import org.apache.hugegraph.id.Id;

/**
 * The order of aggregated groups. Every Store sorts its groups this way and the client merges
 * them the same way, so equal groups from different Stores are always next to each other.
 */
public final class GroupKeyOrder {

    private GroupKeyOrder() {
    }

    /**
     * Positions of the group keys in comparison order: the ORDER BY keys, then the remaining
     * group keys, which make the order of distinct groups unambiguous.
     */
    public static List<Integer> of(List<Id> groupBy, List<Id> orderBy) {
        List<Integer> order = new ArrayList<>();
        if (groupBy == null) {
            return order;
        }
        if (orderBy != null) {
            for (Id id : orderBy) {
                int index = groupBy.indexOf(id);
                if (index >= 0) {
                    order.add(index);
                }
            }
        }
        for (int i = 0; i < groupBy.size(); i++) {
            if (!order.contains(i)) {
                order.add(i);
            }
        }
        return order;
    }
}
