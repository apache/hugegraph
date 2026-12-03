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

import java.io.IOException;
import java.util.List;

import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hugegraph.exception.BackendException;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.type.define.HugeKeys;
import org.apache.hugegraph.util.StringEncoding;
import org.junit.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

public class HbaseVersionWriteTest {

    private static final String TABLE = "m";
    private static final byte[] KEY = {HugeKeys.VERSION.code()};
    private static final byte[] COLUMN = Bytes.toBytes(HugeType.META.string());
    private static final String VERSION = "1.2";

    @Test
    public void testWriteVersionCommitsAndCanBeReadInAnotherSession() {
        HbaseTables.Meta meta = new HbaseTables.Meta();
        HbaseSessions.Session writer = Mockito.mock(HbaseSessions.Session.class);
        Mockito.when(writer.commit()).thenReturn(1);

        meta.writeVersion(writer, VERSION);

        verifyCommit(writer);
        Mockito.verifyNoMoreInteractions(writer);

        HbaseSessions.Session reader = Mockito.mock(HbaseSessions.Session.class);
        HbaseSessions.RowIterator rows = Mockito.mock(HbaseSessions.RowIterator.class);
        Mockito.when(reader.get(TABLE, HbaseTable.CF, KEY)).thenReturn(rows);
        Mockito.when(rows.hasNext()).thenReturn(true);
        Mockito.when(rows.next()).thenReturn(Result.create(List.of(
                new KeyValue(KEY, HbaseTable.CF, COLUMN, StringEncoding.encode(VERSION)))));
        Assert.assertEquals(VERSION, meta.readVersion(reader));
    }

    @Test
    public void testCommitFailureIsPropagatedAfterRollback() {
        HbaseTables.Meta meta = new HbaseTables.Meta();
        HbaseSessions.Session session = Mockito.mock(HbaseSessions.Session.class);
        IOException cause = new IOException("fixture version write failed");
        BackendException commitFailure = new BackendException("Failed to commit", cause);
        Mockito.when(session.commit()).thenThrow(commitFailure);

        BackendException actual = Assert.assertThrows(BackendException.class,
                                                      () -> meta.writeVersion(session, VERSION));

        Assert.assertSame(commitFailure, actual);
        Assert.assertSame(cause, actual.getCause());
        Assert.assertEquals(0, actual.getSuppressed().length);
        verifyCommit(session).verify(session).rollback();
        Mockito.verifyNoMoreInteractions(session);
    }

    @Test
    public void testRollbackFailureDoesNotHideCommitFailure() {
        HbaseTables.Meta meta = new HbaseTables.Meta();
        HbaseSessions.Session session = Mockito.mock(HbaseSessions.Session.class);
        BackendException commitFailure = new BackendException("Failed to commit");
        IllegalStateException rollbackFailure = new IllegalStateException("Failed to roll back");
        Mockito.when(session.commit()).thenThrow(commitFailure);
        Mockito.doThrow(rollbackFailure).when(session).rollback();

        BackendException actual = Assert.assertThrows(BackendException.class,
                                                      () -> meta.writeVersion(session, VERSION));

        Assert.assertSame(commitFailure, actual);
        Assert.assertArrayEquals(new Throwable[]{rollbackFailure}, actual.getSuppressed());
        verifyCommit(session).verify(session).rollback();
        Mockito.verifyNoMoreInteractions(session);
    }

    private static InOrder verifyCommit(HbaseSessions.Session session) {
        InOrder ordered = Mockito.inOrder(session);
        ordered.verify(session).put(TABLE, HbaseTable.CF, KEY, COLUMN, StringEncoding.encode(VERSION));
        ordered.verify(session).commit();
        return ordered;
    }
}
