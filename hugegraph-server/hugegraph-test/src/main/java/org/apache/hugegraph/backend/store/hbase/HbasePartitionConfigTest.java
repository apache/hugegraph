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

package org.apache.hugegraph.backend.store.hbase;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hugegraph.config.ConfigException;
import org.apache.hugegraph.config.ConfigOption;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.serializer.BytesBuffer;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.type.HugeType;
import org.junit.Test;
import org.mockito.Mockito;

public class HbasePartitionConfigTest {

    @Test
    public void testPartitionedSerializerRejectsZeroBeforeWritingKeys() {
        for (ConfigOption<Integer> option : options()) {
            HugeConfig config = invalidConfig(true, option, 0);
            assertInvalid(option, 0, () -> new HbaseSerializer(config));
        }
    }

    @Test
    public void testStoreRejectsZeroBeforeUsingExistingSession() {
        for (ConfigOption<Integer> option : options()) {
            HugeConfig config = invalidConfig(true, option, 0);
            HbaseStore store = graphStore(config);
            HbaseSessions session = Mockito.mock(HbaseSessions.class);
            Whitebox.setInternalState(store, "sessions", session);
            assertInvalid(option, 0, () -> store.open(config));
            Mockito.verifyNoInteractions(session);
        }
    }

    @Test
    public void testSerializerAndStoreRejectOverflowInBothModes() {
        int overflow = Short.MAX_VALUE + 1;
        for (boolean enabled : new boolean[]{true, false}) {
            for (ConfigOption<Integer> option : options()) {
                HugeConfig config = invalidConfig(enabled, option, overflow);
                HbaseStore store = graphStore(config);
                HbaseSessions session = Mockito.mock(HbaseSessions.class);
                Whitebox.setInternalState(store, "sessions", session);
                assertInvalid(option, overflow, () -> new HbaseSerializer(config));
                assertInvalid(option, overflow, () -> store.open(config));
                Mockito.verifyNoInteractions(session);
            }
        }
    }

    @Test
    public void testDisabledZeroKeepsExistingTablesAndUnprefixedKeys() throws Exception {
        HugeConfig config = config(false, 0, 0);
        HbaseStore store = graphStore(config);
        HbaseSessions sessions = Mockito.mock(HbaseSessions.class);
        Mockito.when(sessions.opened()).thenReturn(true);
        Mockito.when(sessions.existsNamespace()).thenReturn(true);
        Mockito.when(sessions.existsTable(Mockito.anyString())).thenReturn(true);
        Whitebox.setInternalState(store, "sessions", sessions);

        store.open(config);

        Assert.assertTrue(store.initialized());
        Mockito.verify(sessions).useSession();
        Mockito.verify(sessions, Mockito.never()).createPreSplitTable(
                Mockito.anyString(), Mockito.anyList(), Mockito.anyShort());
        Id id = IdGenerator.of(190L);
        byte[] expected = BytesBuffer.allocate(1 + id.length()).writeId(id).bytes();
        Assert.assertArrayEquals(expected,
                                 new HbaseSerializer(config).writeId(HugeType.VERTEX, id)
                                                            .id().asBytes());
    }

    @Test
    public void testDisabledZeroCreatesOneRegionAndKeepsPositiveSplitCounts() throws Exception {
        HugeConfig config = config(false, 0, 3);
        HbaseStore store = graphStore(config);
        HbaseSessions sessions = Mockito.spy(new HbaseSessions(config, "fixture", "g"));
        Mockito.doReturn(false).when(sessions).closed();
        Connection connection = Mockito.mock(Connection.class);
        Admin admin = Mockito.mock(Admin.class);
        Mockito.when(connection.getAdmin()).thenReturn(admin);
        Whitebox.setInternalState(sessions, "hbase", connection);
        Whitebox.setInternalState(store, "sessions", sessions);

        store.open(config);
        store.init();

        verifySplitCount(admin, "g_v", 0);
        verifySplitCount(admin, "g_ie", 2);
        verifySplitCount(admin, "g_oe", 2);
    }

    @Test
    public void testPositiveEndpointsKeepTheExistingKeyFormat() {
        HbaseSerializer serializer = new HbaseSerializer(config(true, Short.MAX_VALUE, 1));
        Id id = IdGenerator.of(190L);
        short partition = (short) Math.abs(Arrays.hashCode(id.asBytes()) % Short.MAX_VALUE);
        byte[] expected = BytesBuffer.allocate(3 + id.length()).writeShort(partition)
                                     .writeId(id).bytes();

        Assert.assertArrayEquals(expected, serializer.writeId(HugeType.VERTEX, id).id().asBytes());
        Assert.assertEquals((short) 0, serializer.getPartition(HugeType.EDGE, id));
    }

    private static void verifySplitCount(Admin admin, String table, int splitCount) throws Exception {
        Mockito.verify(admin).createTable(
                Mockito.argThat((TableDescriptor descriptor) ->
                        descriptor.getTableName().equals(TableName.valueOf("fixture", table))),
                Mockito.argThat((byte[][] splits) -> {
                    if (splits.length != splitCount) {
                        return false;
                    }
                    for (int index = 0; index < splitCount; index++) {
                        if (Bytes.toShort(splits[index]) != index + 1) {
                            return false;
                        }
                    }
                    return true;
                }));
    }

    private static List<ConfigOption<Integer>> options() {
        return List.of(HbaseOptions.HBASE_VERTEX_PARTITION, HbaseOptions.HBASE_EDGE_PARTITION);
    }

    private static HugeConfig invalidConfig(boolean enabled, ConfigOption<Integer> option, int count) {
        return config(enabled, option == HbaseOptions.HBASE_VERTEX_PARTITION ? count : 10,
                      option == HbaseOptions.HBASE_EDGE_PARTITION ? count : 30);
    }

    private static HugeConfig config(boolean enabled, int vertices, int edges) {
        return new HugeConfig(Map.of(HbaseOptions.HBASE_ENABLE_PARTITION.name(), enabled,
                                     HbaseOptions.HBASE_VERTEX_PARTITION.name(), vertices,
                                     HbaseOptions.HBASE_EDGE_PARTITION.name(), edges));
    }

    private static HbaseStore graphStore(HugeConfig config) {
        return new HbaseStore.HbaseGraphStore(config, null, "fixture", "g");
    }

    private static void assertInvalid(ConfigOption<Integer> option, int count, Runnable operation) {
        ConfigException failure = Assert.assertThrows(ConfigException.class, operation::run);
        Assert.assertTrue(failure.getMessage().contains(option.name()));
        Assert.assertTrue(failure.getMessage().contains(Integer.toString(count)));
    }
}
