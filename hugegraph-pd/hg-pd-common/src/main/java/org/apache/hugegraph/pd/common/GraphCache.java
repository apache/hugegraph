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

package org.apache.hugegraph.pd.common;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock.WriteLock;

import org.apache.hugegraph.pd.grpc.Metapb.Graph;
import org.apache.hugegraph.pd.grpc.Metapb.Partition;

import com.google.common.collect.ImmutableRangeMap;
import com.google.common.collect.Range;
import com.google.common.collect.RangeMap;
import com.google.common.collect.TreeRangeMap;

import lombok.AccessLevel;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

@Data
@Slf4j
public class GraphCache {

    private Graph graph;
    private AtomicBoolean initialized = new AtomicBoolean(false);
    private AtomicBoolean writing = new AtomicBoolean(false);
    private ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private Map<Integer, AtomicBoolean> state = new ConcurrentHashMap<>();
    private volatile Map<Integer, Partition> partitions = new ConcurrentHashMap<>();
    private volatile RangeMap<Long, Integer> range = TreeRangeMap.create();
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    private volatile long routingRevision;
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    private volatile ImmutableRangeMap<Long, Partition> routes = ImmutableRangeMap.of();

    public GraphCache(Graph graph) {
        this.graph = graph;
    }

    public void init(List<Partition> partitions) {
        WriteLock writeLock = lock.writeLock();
        writeLock.lock();
        try {
            replaceRoutes(partitions);
        } finally {
            writeLock.unlock();
        }
    }

    private void replaceRoutes(List<Partition> refreshedPartitions) {
        Map<Integer, Partition> nextPartitions = new ConcurrentHashMap<>(refreshedPartitions.size(), 1);
        RangeMap<Long, Integer> nextRange = TreeRangeMap.create();
        for (Partition partition : refreshedPartitions) {
            nextPartitions.put(partition.getId(), partition);
            nextRange.put(Range.closedOpen(partition.getStartKey(), partition.getEndKey()),
                          partition.getId());
        }
        ImmutableRangeMap<Long, Partition> nextRoutes = buildRoutes(nextRange, nextPartitions);
        partitions = nextPartitions;
        range = nextRange;
        routes = nextRoutes;
        routingRevision++;
    }

    public Partition getPartitionByCode(long code) {
        return routes.get(code);
    }

    public long routingRevision() {
        return routingRevision;
    }

    /**
     * Apply a refresh only if no cached route was written while its RPC was in flight.
     */
    public void refreshIfUnchanged(long revision, List<Partition> refreshedPartitions) {
        WriteLock writeLock = lock.writeLock();
        writeLock.lock();
        try {
            if (routingRevision == revision) {
                replaceRoutes(refreshedPartitions);
                initialized.set(true);
            }
        } finally {
            writeLock.unlock();
        }
    }

    public void updatePartitionIfUnchanged(long revision, Partition partition) {
        WriteLock writeLock = lock.writeLock();
        writeLock.lock();
        try {
            // Publishing a direct fallback before initialization would invalidate the next load.
            if (initialized.get() && routingRevision == revision) {
                updatePartition(partition);
            }
        } finally {
            writeLock.unlock();
        }
    }

    public Partition getPartition(Integer id) {
        return partitions.get(id);
    }

    public Partition addPartition(Integer id, Partition p) {
        return partitions.put(id, p);
    }

    public Partition removePartition(Integer id) {
        WriteLock writeLock = lock.writeLock();
        writeLock.lock();
        try {
            Partition p = partitions.remove(id);
            if (p == null) {
                return null;
            }
            removeOwnedRanges(id, range);
            routes = buildRoutes(range, partitions);
            return p;
        } finally {
            // Logically invalidates even a route present only in an in-flight PD response.
            routingRevision++;
            writeLock.unlock();
        }
    }

    public void removePartitions() {
        WriteLock writeLock = lock.writeLock();
        writeLock.lock();
        try {
            state.clear();
            reset();
            initialized.set(false);
        } finally {
            writeLock.unlock();
        }
    }

    /*
     * Requires external write lock
     * */
    public void reset() {
        partitions.clear();
        range.clear();
        routes = ImmutableRangeMap.of();
        routingRevision++;
    }

    public boolean updatePartition(Partition partition) {
        int partId = partition.getId();
        WriteLock writeLock = lock.writeLock();
        writeLock.lock();
        try {
            if (partition.getStartKey() > partition.getEndKey()) {
                log.warn("Ignoring reversed range for partition {}", partId);
                return false;
            }
            Partition previous = getPartition(partId);
            if (partition.equals(previous)) {
                return false;
            }
            if (previous == null || previous.getStartKey() != partition.getStartKey() ||
                previous.getEndKey() != partition.getEndKey()) {
                if (previous != null) {
                    long start = previous.getStartKey();
                    long end = previous.getEndKey();
                    RangeMap<Long, Integer> candidates = start <= end ?
                            range.subRangeMap(Range.closedOpen(start, end)) : range;
                    removeOwnedRanges(partId, candidates);
                }
                range.put(Range.closedOpen(partition.getStartKey(), partition.getEndKey()), partId);
            }
            addPartition(partId, partition);
            routes = buildRoutes(range, partitions);
        } finally {
            // Publish the route view before advancing the revision for pending refreshes.
            // Even an identical notification invalidates an earlier pending refresh.
            routingRevision++;
            writeLock.unlock();
        }
        return true;
    }

    private void removeOwnedRanges(int partitionId, RangeMap<Long, Integer> candidates) {
        List<Range<Long>> owned = candidates.asMapOfRanges().entrySet().stream()
                                      .filter(entry -> entry.getValue() == partitionId)
                                      .map(Map.Entry::getKey).toList();
        owned.forEach(range::remove);
    }

    private static ImmutableRangeMap<Long, Partition> buildRoutes(RangeMap<Long, Integer> ranges,
                                                                  Map<Integer, Partition> partitions) {
        ImmutableRangeMap.Builder<Long, Partition> snapshot = ImmutableRangeMap.builder();
        ranges.asMapOfRanges().forEach((bounds, id) -> {
            Partition partition = partitions.get(id);
            if (partition != null) {
                snapshot.put(bounds, partition);
            }
        });
        return snapshot.build();
    }

}
