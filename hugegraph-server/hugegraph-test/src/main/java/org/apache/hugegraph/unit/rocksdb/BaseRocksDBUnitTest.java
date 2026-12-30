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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;

import org.apache.hugegraph.backend.store.rocksdb.RocksDBSessions;
import org.apache.hugegraph.backend.store.rocksdb.RocksDBStdSessions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.hugegraph.unit.FakeObjects;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.rules.TemporaryFolder;
import org.rocksdb.RocksDBException;

public class BaseRocksDBUnitTest extends BaseUnitTest {

    protected static final String TABLE = "test-table";

    @Rule
    public final TemporaryFolder directory = TemporaryFolder.builder().assureDeletion().build();

    protected RocksDBSessions rocks;

    protected String dbPath() {
        return this.directory.getRoot().toPath().resolve("rocksdb").toString();
    }

    protected String snapshotPath() {
        return this.directory.getRoot().toPath().resolve("snapshot").toString();
    }

    @Before
    public void setup() throws RocksDBException {
        this.rocks = open(TABLE, this.dbPath());
        this.rocks.session();
    }

    @After
    public void teardown() throws RocksDBException {
        this.clearData();
        close(this.rocks);
    }

    protected void put(String key, String value) {
        this.rocks.session().put(TABLE, getBytes(key), getBytes(value));
        this.commit();
    }

    protected String get(String key) throws RocksDBException {
        return getString(this.rocks.session().get(TABLE, getBytes(key)));
    }

    protected void clearData() {
        for (String table : new ArrayList<>(this.rocks.openedTables())) {
            this.rocks.session().deleteRange(table, new byte[]{0}, new byte[]{-1});
        }
        this.commit();
    }

    protected void commit() {
        try {
            this.rocks.session().commit();
        } finally {
            this.rocks.session().rollback();
        }
    }

    protected static byte[] getBytes(String str) {
        return str.getBytes();
    }

    protected static String getString(byte[] bytes) {
        return bytes == null ? null : new String(bytes);
    }

    protected static byte[] getBytes(long val) {
        ByteBuffer buf = ByteBuffer.allocate(8).order(ByteOrder.nativeOrder());
        buf.putLong(val);
        return buf.array();
    }

    protected static long getLong(byte[] bytes) {
        ByteBuffer buf = ByteBuffer.wrap(bytes).order(ByteOrder.nativeOrder());
        return buf.getLong();
    }

    private static RocksDBSessions open(String table, String dbPath)
                                   throws RocksDBException {
        HugeConfig config = FakeObjects.newConfig();
        RocksDBSessions rocks = new RocksDBStdSessions(config, "db", "store",
                                                       dbPath, dbPath);
        rocks.createTable(table);
        return rocks;
    }

    private static void close(RocksDBSessions rocks) throws RocksDBException {
        for (String table : new ArrayList<>(rocks.openedTables())) {
            if ("default".equals(table)) {
                continue;
            }
            rocks.dropTable(table);
        }
        rocks.close();
    }
}
