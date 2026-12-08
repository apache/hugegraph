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

package org.apache.hugegraph.unit.rocksdb;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.apache.hugegraph.backend.store.rocksdb.RocksDBIngester;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.EnvOptions;
import org.rocksdb.IngestExternalFileOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.SstFileWriter;

public class RocksDBIngesterTest {

    @Rule
    public final TemporaryFolder temp = new TemporaryFolder();

    @Test
    public void testReleasesOptionsAfterSuccessfulAndFailedIngests() throws Exception {
        RocksDB.loadLibrary();
        Path firstSst = this.temp.newFolder("first").toPath().resolve("data.sst");
        Path secondSst = this.temp.newFolder("second").toPath().resolve("data.sst");
        byte[] firstKey = bytes("first-key");
        byte[] secondKey = bytes("second-key");
        byte[] firstValue = bytes("first-value");
        byte[] secondValue = bytes("second-value");
        writeSst(firstSst, firstKey, firstValue);
        writeSst(secondSst, secondKey, secondValue);
        String dbPath = this.temp.newFolder("db").getAbsolutePath();
        List<IngestExternalFileOptions> usedOptions = new ArrayList<>();

        try (Options dbOptions = new Options().setCreateIfMissing(true)) {
            try (RocksDB db = RocksDB.open(dbOptions, dbPath)) {
                RocksDB observed = Mockito.mock(RocksDB.class);
                Mockito.doAnswer(call -> {
                    IngestExternalFileOptions options = call.getArgument(2);
                    usedOptions.add(options);
                    Assert.assertTrue(options.isOwningHandle());
                    Assert.assertTrue(options.moveFiles());
                    db.ingestExternalFile(call.getArgument(0), call.getArgument(1), options);
                    return null;
                }).when(observed).ingestExternalFile(Mockito.any(), Mockito.anyList(), Mockito.any());

                ColumnFamilyHandle cf = db.getDefaultColumnFamily();
                RocksDBIngester ingester = new RocksDBIngester(observed);
                ingester.ingest(cf, List.of());
                Assert.assertTrue(usedOptions.isEmpty());

                Assert.assertEquals(List.of(firstSst.toString()),
                                    ingester.ingest(firstSst.getParent(), cf));
                boolean firstOptionsReleased = !usedOptions.get(0).isOwningHandle();
                Assert.assertFalse(Files.exists(firstSst));
                Assert.assertArrayEquals(firstValue, db.get(firstKey));

                Assert.assertThrows(RocksDBException.class,
                                    () -> ingester.ingest(cf, List.of(firstSst.toString())));
                boolean failedOptionsReleased = !usedOptions.get(1).isOwningHandle();

                ingester.ingest(cf, List.of(secondSst.toString()));
                Assert.assertFalse(Files.exists(secondSst));
                Assert.assertEquals(3, usedOptions.size());
                Assert.assertTrue("Options stay open after a successful ingest", firstOptionsReleased);
                Assert.assertTrue("Options stay open after a failed ingest", failedOptionsReleased);
                Assert.assertFalse(usedOptions.get(2).isOwningHandle());
                Assert.assertNotSame(usedOptions.get(0), usedOptions.get(1));
                Assert.assertNotSame(usedOptions.get(1), usedOptions.get(2));
            } finally {
                // Clean up even when the regression fails against the old implementation.
                usedOptions.forEach(IngestExternalFileOptions::close);
            }

            try (RocksDB reopened = RocksDB.open(dbOptions, dbPath)) {
                Assert.assertArrayEquals(firstValue, reopened.get(firstKey));
                Assert.assertArrayEquals(secondValue, reopened.get(secondKey));
            }
        }
    }

    private static void writeSst(Path path, byte[] key, byte[] value) throws RocksDBException {
        try (EnvOptions env = new EnvOptions();
             Options options = new Options();
             SstFileWriter writer = new SstFileWriter(env, options)) {
            writer.open(path.toString());
            writer.put(key, value);
            writer.finish();
        }
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
