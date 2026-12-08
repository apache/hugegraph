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

package org.apache.hugegraph.store.meta;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.apache.commons.io.FileUtils;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.store.meta.base.GlobalMetaStore;
import org.apache.hugegraph.store.options.HgStoreEngineOptions;
import org.apache.hugegraph.store.options.MetadataOptions;
import org.apache.hugegraph.store.util.HgStoreException;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class StoreMetadata extends GlobalMetaStore {

    protected final static int Store_DataFmt_Version = 1;
    private static final double DATA_USAGE_THRESHOLD = 0.20;
    private final List<String> dataLocations;
    private final List<String> raftLocations;
    private final Function<String, File> dataDirectory;
    private Store store = null;

    public StoreMetadata(MetadataOptions options) {
        this(options, File::new);
    }

    StoreMetadata(MetadataOptions options, Function<String, File> dataDirectory) {
        super(options);
        dataLocations = Arrays.asList(options.getDataPath().split(","));
        raftLocations = Arrays.asList(options.getRaftPath().split(","));
        this.dataDirectory = dataDirectory;
    }

    public List<String> getDataLocations() {
        return dataLocations;
    }

    public List<String> getRaftLocations() {
        return raftLocations;
    }

    public Store load() {
        // For the case of multi-directory storage, pre-create folders to facilitate pd-side file
        // storage statistics.
        dataLocations.forEach(path -> {
            String strPath = Paths.get(path).toAbsolutePath().toString();
            File dbFile = new File(strPath);
            if (!dbFile.exists()) {
                dbFile.mkdir();
            }
        });

        raftLocations.forEach(path -> {
            String strPath = Paths.get(path).toAbsolutePath().toString();
            File dbFile = new File(strPath);
            if (!dbFile.exists()) {
                dbFile.mkdir();
            }
        });

        byte[] key = MetadataKeyHelper.getStoreKey();
        byte[] value = get(key);
        if (value != null) {
            try {
                Metapb.Store protoObj = Metapb.Store.parseFrom(value);
                if (protoObj != null) {
                    store = new Store(protoObj);
                }
            } catch (Exception e) {
                throw new HgStoreException(HgStoreException.EC_FAIL, e);
            }
        }
        if (store == null) {
            store = new Store(Store_DataFmt_Version);
        }
        checkDataFmtCompatible();
        return store;
    }

    public Store getStore() {
        return store;
    }

    public void save(Store store) {
        byte[] key = MetadataKeyHelper.getStoreKey();
        put(key, store.getProtoObj().toByteArray());
        this.store = store;
    }

    public void checkDataFmtCompatible() {
        if (store == null || store.getDataVersion() != Store_DataFmt_Version) {
            throw new HgStoreException(HgStoreException.EC_DATAFMT_NOT_SUPPORTED,
                                       String.format(
                                               "Incompatible data format, data format version is " +
                                               "%d, supported version is %d",
                                               store.getDataVersion(), Store_DataFmt_Version));
        }
    }

    public Metapb.PartitionStore getPartitionStore(int partitionId) {
        byte[] key = MetadataKeyHelper.getPartitionStoreKey(partitionId);
        return get(Metapb.PartitionStore.parser(), key);
    }

    /**
     * Delete the storage metadata corresponding to the specified partition.
     *
     * @param partitionId Partition ID.
     */
    public void removePartitionStore(int partitionId) {
        byte[] key = MetadataKeyHelper.getPartitionStoreKey(partitionId);
        delete(key);
    }

    public List<Metapb.PartitionStore> getPartitionStores() {
        byte[] key = MetadataKeyHelper.getPartitionStorePrefix();
        return scan(Metapb.PartitionStore.parser(), key);
    }

    public void savePartitionStore(Metapb.PartitionStore partitionStore) {
        byte[] key = MetadataKeyHelper.getPartitionStoreKey(partitionStore.getPartitionId());
        put(key, partitionStore.toByteArray());
    }

    public Metapb.PartitionRaft getPartitionRaft(int partitionId) {
        byte[] key = MetadataKeyHelper.getPartitionRaftKey(partitionId);
        return get(Metapb.PartitionRaft.parser(), key);
    }

    public List<Metapb.PartitionRaft> getPartitionRafts() {
        byte[] key = MetadataKeyHelper.getPartitionRaftPrefix();
        return scan(Metapb.PartitionRaft.parser(), key);
    }

    public void savePartitionRaft(Metapb.PartitionRaft partitionRaft) {
        byte[] key = MetadataKeyHelper.getPartitionRaftKey(partitionRaft.getPartitionId());
        put(key, partitionRaft.toByteArray());
    }

    private String getMinDataLocation() {
        Map<String, Long> usableSpace = new LinkedHashMap<>();
        boolean useCapacity = false;
        for (String location : this.dataLocations) {
            File directory = this.dataDirectory.apply(location);
            try {
                if (!directory.isDirectory()) {
                    Files.createDirectories(directory.toPath());
                }
            } catch (IOException e) {
                log.warn("Skip unavailable Store data directory {}: {}", location, e.toString());
                continue;
            }

            long capacity = directory.getTotalSpace();
            long usable = directory.getUsableSpace();
            if (!directory.canWrite() || capacity <= 0 || usable <= 0) {
                log.warn("Skip Store data directory without writable space: {}", location);
                continue;
            }
            usableSpace.put(location, usable);
            if (!useCapacity) {
                useCapacity = FileUtils.sizeOfDirectory(directory) / (double) capacity >=
                              DATA_USAGE_THRESHOLD;
            }
        }
        if (usableSpace.isEmpty()) {
            throw new HgStoreException(HgStoreException.EC_FAIL,
                                       "No writable Store data directory with available space");
        }
        if (!useCapacity) {
            return this.getLocationByPartitionCount(usableSpace);
        }

        usableSpace.replaceAll((location, usable) -> usable - this.getLocDbSizeDelta(location));
        log.info("Allocate DB path using estimated remaining space in bytes: {}", usableSpace);
        return usableSpace.entrySet().stream().max(Map.Entry.comparingByValue())
                          .orElseThrow().getKey();
    }

    private String getLocationByPartitionCount(Map<String, Long> usableSpace) {
        Map<String, Integer> counts = new LinkedHashMap<>();
        usableSpace.keySet().forEach(location -> counts.put(location, 0));
        this.getPartitionStores().forEach(partition -> {
            counts.computeIfPresent(partition.getStoreLocation(), (location, count) -> count + 1);
        });
        log.info("Allocate DB path using partition count: {}", counts);
        return counts.entrySet().stream().min(Map.Entry.comparingByValue())
                     .orElseThrow().getKey();
    }

    // Allow each existing partition directory to grow to the largest current partition size.
    private long getLocDbSizeDelta(String path) {
        String dbPath = new File(path, HgStoreEngineOptions.DB_Path_Prefix).getPath();
        File[] databases = this.dataDirectory.apply(dbPath).listFiles(File::isDirectory);
        if (databases == null) {
            return 0;
        }

        long max = 0;
        long sum = 0;
        int count = 0;
        for (File database : databases) {
            long size;
            try {
                size = FileUtils.sizeOfDirectory(database);
            } catch (IllegalArgumentException e) {
                // RocksDB can remove an old database after directory enumeration.
                if (Files.notExists(database.toPath(), LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                throw e;
            }
            max = Math.max(max, size);
            sum += size;
            count++;
        }
        return max * count - sum;
    }

    private String getMinRaftLocation() {
        Map<String, Integer> counter = new HashMap<>();
        raftLocations.forEach(l -> {
            counter.put(l, Integer.valueOf(0));
        });

        getPartitionRafts().forEach(ptRaft -> {
            if (counter.containsKey(ptRaft.getRaftLocation())) {
                counter.put(ptRaft.getRaftLocation(), counter.get(ptRaft.getRaftLocation()) + 1);
            }
        });

        int min = Integer.MAX_VALUE;
        String location = "";
        for (String k : counter.keySet()) {
            if (counter.get(k) < min) {
                min = counter.get(k);
                location = k;
            }
        }
        return location;
    }

    /**
     * Get the location of the partitioned data storage, if distributed data does not exist,
     * automatically create a new location.
     *
     * @param partitionId
     * @return
     */
    public String getPartitionStoreLocation(int partitionId, String dbName) {
        Metapb.PartitionStore location = getPartitionStore(partitionId);
        if (location == null) {
            synchronized (this) {
                location = getPartitionStore(partitionId);
                if (location == null) {
                    location = Metapb.PartitionStore.newBuilder()
                                                    .setPartitionId(partitionId)
                                                    .setStoreLocation(getMinDataLocation())
                                                    .build();
                    savePartitionStore(location);
                }
            }
        }
        return location.getStoreLocation();
    }

    public String getPartitionRaftLocation(int partitionId) {
        Metapb.PartitionRaft location = getPartitionRaft(partitionId);
        if (location == null) {
            synchronized (this) {
                location = getPartitionRaft(partitionId);
                if (location == null) {
                    // Find the storage with the least number of partitions
                    location = Metapb.PartitionRaft.newBuilder()
                                                   .setPartitionId(partitionId)
                                                   .setRaftLocation(getMinRaftLocation())
                                                   .build();
                    // TODO: Select the path with the fewest partitions.
                    savePartitionRaft(location);
                }
            }
        }
        return location.getRaftLocation();
    }
}
