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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.io.File;
import java.io.FileFilter;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

import org.apache.commons.io.FileUtils;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.rocksdb.access.RocksDBFactory;
import org.apache.hugegraph.rocksdb.access.RocksDBSession;
import org.apache.hugegraph.store.options.MetadataOptions;
import org.apache.hugegraph.store.rocksdb.BaseRocksDbTest;
import org.apache.hugegraph.store.util.HgStoreException;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class StoreMetadataPlacementTest extends BaseRocksDbTest {

    private static final String SMALL_VOLUME = "hugegraph.test.store.placement.smallVolume";
    private static final String LARGE_VOLUME = "hugegraph.test.store.placement.largeVolume";

    @Rule
    public final TemporaryFolder directory = TemporaryFolder.builder()
            .parentFolder(System.getProperty(LARGE_VOLUME) == null ? null :
                          new File(System.getProperty(LARGE_VOLUME)))
            .assureDeletion().build();
    private final String metadataDb = "store-placement-" + UUID.randomUUID();

    @After
    public void closeMetadata() {
        RocksDBFactory.getInstance().releaseGraphDB(this.metadataDb);
    }

    @Test
    public void testBelowThresholdUsesPartitionCount() throws Exception {
        Path first = this.directory.newFolder("first").toPath();
        Path second = this.directory.newFolder("second").toPath();
        StoreMetadata metadata = this.metadata(first, second);
        saveAssignment(metadata, 1, second);

        assertEquals(first.toString(), metadata.getPartitionStoreLocation(2, "partition-2"));
        assertEquals(second.toString(), metadata.getPartitionStore(1).getStoreLocation());
    }

    @Test
    public void testUnavailableLocationDoesNotTakeNewPartitions() throws Exception {
        Path invalid = this.directory.newFile("file-instead-of-directory").toPath();
        Path valid = this.directory.newFolder("valid").toPath();
        StoreMetadata metadata = this.metadata(valid, invalid);
        saveAssignment(metadata, 1, valid);
        saveAssignment(metadata, 2, invalid);
        saveAssignment(metadata, 3, valid);

        assertEquals(valid.toString(), metadata.getPartitionStoreLocation(4, "partition-4"));
        assertEquals(invalid.toString(), metadata.getPartitionStoreLocation(2, "partition-2"));
    }

    @Test
    public void testNoAvailableLocationLeavesPartitionUnassigned() throws Exception {
        Path invalid = this.directory.newFile("not-a-directory").toPath();
        StoreMetadata metadata = this.metadata(invalid);

        assertThrows(HgStoreException.class,
                     () -> metadata.getPartitionStoreLocation(1, "partition-1"));
        assertNull(metadata.getPartitionStore(1));
    }

    @Test
    public void testUnavailablePrimaryPathPreventsOpeningMetadata() throws Exception {
        Path invalid = this.directory.newFile("blocked-primary").toPath();
        Path valid = this.directory.newFolder("secondary").toPath();
        StoreMetadata metadata = new StoreMetadata(options(invalid, valid));

        assertThrows(RuntimeException.class,
                     () -> metadata.getPartitionStoreLocation(1, "partition-1"));
        assertTrue(Files.isRegularFile(invalid));
        assertEquals(0, valid.toFile().list().length);
    }

    @Test
    public void testCapacityThresholdWithControlledVolumes() throws Exception {
        Path first = this.directory.newFolder("smaller").toPath();
        Path second = this.directory.newFolder("larger").toPath();
        StoreMetadata metadata = this.metadata(
                Map.of(first, new DiskSpace(1000, 700), second, new DiskSpace(4000, 3500)),
                first, second);
        saveAssignment(metadata, 1, second);
        saveAssignment(metadata, 2, second);
        Path data = first.resolve("db/00001/data.sst");

        sizeFile(data, 199);
        assertEquals(first.toString(), metadata.getPartitionStoreLocation(3, "partition-3"));
        sizeFile(data, 200);
        assertEquals(second.toString(), metadata.getPartitionStoreLocation(4, "partition-4"));
        assertEquals(first.toString(), metadata.getPartitionStoreLocation(3, "partition-3"));
    }

    @Test
    public void testEstimatedGrowthWithControlledVolumes() throws Exception {
        Path first = this.directory.newFolder("growth-reserved").toPath();
        Path second = this.directory.newFolder("growth-free").toPath();
        sizeFile(first.resolve("db/00001/data.sst"), 500);
        sizeFile(first.resolve("db/00002/data.sst"), 100);
        Files.createFile(first.resolve("db/README"));
        StoreMetadata metadata = this.metadata(
                Map.of(first, new DiskSpace(2000, 1400), second, new DiskSpace(2000, 1200)),
                first, second);

        assertEquals(second.toString(), metadata.getPartitionStoreLocation(1, "partition-1"));
    }

    @Test
    public void testCapacityModeIgnoresDatabaseDeletedAfterEnumeration() throws Exception {
        Path first = this.directory.newFolder("growth-after-deletion").toPath();
        Path second = this.directory.newFolder("alternative").toPath();
        Path removed = first.resolve("db/00002");
        sizeFile(first.resolve("db/00001/data.sst"), 500);
        sizeFile(removed.resolve("data.sst"), 100);
        Map<Path, DiskSpace> space = Map.of(first, new DiskSpace(2000, 1400),
                                          second, new DiskSpace(2000, 1200));
        StoreMetadata metadata = this.metadata(location -> {
            if (!Path.of(location).equals(removed.getParent())) {
                return dataDirectory(location, space);
            }
            return new File(location) {
                @Override
                public File[] listFiles(FileFilter filter) {
                    File[] databases = super.listFiles(filter);
                    try {
                        FileUtils.deleteDirectory(removed.toFile());
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                    return databases;
                }
            };
        }, first, second);

        assertEquals(first.toString(), metadata.getPartitionStoreLocation(1, "partition-1"));
        assertTrue(Files.notExists(removed));
        assertEquals(first.toString(), metadata.getPartitionStore(1).getStoreLocation());
    }

    @Test
    public void testCapacityModeStartsAtTwentyPercentAcrossVolumes() throws Exception {
        String volume = System.getProperty(SMALL_VOLUME);
        assumeTrue("Supply the path to a small separate test volume", volume != null);
        Path first = Files.createTempDirectory(Path.of(volume), "store-placement-");
        try {
            Path second = this.directory.newFolder("large-volume").toPath();
            assertNotEquals(Files.getFileStore(first), Files.getFileStore(second));
            long capacity = Files.getFileStore(first).getTotalSpace();
            long threshold = (capacity + 4) / 5;
            assertTrue("Use an isolated test volume no larger than 256 MiB",
                       capacity <= 256L * 1024 * 1024);
            assertTrue(second.toFile().getUsableSpace() > first.toFile().getUsableSpace());
            StoreMetadata metadata = this.metadata(first, second);
            saveAssignment(metadata, 1, second);
            saveAssignment(metadata, 2, second);
            Path data = Files.createDirectories(first.resolve("db").resolve("00001"));
            try (RandomAccessFile sst = new RandomAccessFile(data.resolve("fixture.sst").toFile(),
                                                               "rw")) {
                sst.setLength(threshold - 1);
                assertEquals(first.toString(), metadata.getPartitionStoreLocation(3, "partition-3"));
                sst.setLength(threshold);
                assertEquals(second.toString(), metadata.getPartitionStoreLocation(4, "partition-4"));
                assertEquals(first.toString(), metadata.getPartitionStoreLocation(3, "partition-3"));
            }
        } finally {
            FileUtils.deleteDirectory(first.toFile());
        }
    }

    @Test
    public void testCapacityModeAllowsForExistingPartitionGrowth() throws Exception {
        String volume = System.getProperty(SMALL_VOLUME);
        assumeTrue("Supply the path to a small separate test volume", volume != null);
        Path first = Files.createTempDirectory(Path.of(volume), "store-placement-");
        try {
            Path second = this.directory.newFolder("growth-reserved").toPath();
            Path third = this.directory.newFolder("growth-free").toPath();
            assertEquals(Files.getFileStore(second), Files.getFileStore(third));
            long capacity = Files.getFileStore(first).getTotalSpace();
            assertTrue("Use an isolated test volume no larger than 256 MiB",
                       capacity <= 256L * 1024 * 1024);
            sizeFile(first.resolve("db/00001/data.sst"), (capacity + 4) / 5);
            sizeFile(second.resolve("db/00002/data.sst"), 64L * 1024 * 1024);
            sizeFile(second.resolve("db/00003/data.sst"), 1);
            Files.createFile(second.resolve("db/README"));
            StoreMetadata metadata = this.metadata(first, second, third);
            saveAssignment(metadata, 1, first);
            saveAssignment(metadata, 2, second);
            saveAssignment(metadata, 3, second);
            assertEquals(third.toString(), metadata.getPartitionStoreLocation(4, "partition-4"));
        } finally {
            FileUtils.deleteDirectory(first.toFile());
        }
    }

    private static void sizeFile(Path path, long size) throws Exception {
        Files.createDirectories(path.getParent());
        try (RandomAccessFile file = new RandomAccessFile(path.toFile(), "rw")) {
            file.setLength(size);
        }
    }

    private StoreMetadata metadata(Path... locations) throws Exception {
        return this.metadata(Map.of(), locations);
    }

    private StoreMetadata metadata(Map<Path, DiskSpace> space, Path... locations) throws Exception {
        return this.metadata(location -> dataDirectory(location, space), locations);
    }

    private StoreMetadata metadata(Function<String, File> dataDirectory, Path... locations)
                                   throws Exception {
        String metadataPath = this.directory.newFolder("metadata").toString();
        return new StoreMetadata(options(locations), dataDirectory) {
            @Override
            protected RocksDBSession getRocksDBSession() {
                return RocksDBFactory.getInstance().createGraphDB(metadataPath, metadataDb);
            }
        };
    }

    private static File dataDirectory(String location, Map<Path, DiskSpace> space) {
        DiskSpace disk = space.get(Path.of(location));
        if (disk == null) {
            return new File(location);
        }
        return new File(location) {
            @Override
            public long getTotalSpace() {
                return disk.capacity();
            }

            @Override
            public long getUsableSpace() {
                return disk.usable();
            }
        };
    }

    private record DiskSpace(long capacity, long usable) {
    }

    private static MetadataOptions options(Path... locations) {
        MetadataOptions options = new MetadataOptions();
        options.setDataPath(String.join(",", Arrays.stream(locations).map(Path::toString).toList()));
        options.setRaftPath(locations[0].toString());
        return options;
    }

    private static void saveAssignment(StoreMetadata metadata, int id, Path path) {
        metadata.savePartitionStore(Metapb.PartitionStore.newBuilder()
                                                         .setPartitionId(id)
                                                         .setStoreLocation(path.toString())
                                                         .build());
    }
}
