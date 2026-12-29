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

package org.apache.hugegraph.backend.store.mysql;

import java.lang.reflect.Proxy;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hugegraph.backend.BackendException;
import org.apache.hugegraph.backend.query.Query;
import org.apache.hugegraph.type.HugeType;
import org.junit.Assert;
import org.junit.Test;

public class MysqlEntryIteratorTest {

    @Test
    public void testOneRowClosesStatementWithoutIteratorClose() throws Exception {
        AtomicInteger closes = new AtomicInteger();
        MysqlEntryIterator iterator = iterator(1, closes);

        Assert.assertNotNull(iterator.next());
        Assert.assertEquals(1, closes.get());

        iterator.close();
        Assert.assertEquals(1, closes.get());
    }

    @Test
    public void testUnreadRowKeepsStatementOpen() throws Exception {
        AtomicInteger closes = new AtomicInteger();
        MysqlEntryIterator iterator = iterator(2, closes);

        Assert.assertNotNull(iterator.next());
        Assert.assertEquals(0, closes.get());

        Assert.assertNotNull(iterator.next());
        Assert.assertEquals(1, closes.get());
        Assert.assertFalse(iterator.hasNext());
        Assert.assertEquals(1, closes.get());
    }

    @Test
    public void testFetchErrorClosesStatement() throws Exception {
        AtomicInteger closes = new AtomicInteger();
        ResultSetWrapper results = wrapper(0, closes, true);
        MysqlEntryIterator iterator = new MysqlEntryIterator(
                results, new Query(HugeType.VERTEX), (prev, entry) -> entry);

        try {
            iterator.next();
            Assert.fail("expected the failed fetch to be reported");
        } catch (BackendException e) {
            Assert.assertEquals(1, closes.get());
        }
    }

    private static MysqlEntryIterator iterator(int rows, AtomicInteger closes) {
        return new MysqlEntryIterator(wrapper(rows, closes, false),
                                       new Query(HugeType.VERTEX),
                                       (prev, entry) -> entry);
    }

    private static ResultSetWrapper wrapper(int rows, AtomicInteger closes,
                                            boolean failNext) {
        AtomicBoolean closed = new AtomicBoolean();
        AtomicInteger cursor = new AtomicInteger();
        ResultSetMetaData meta = proxy(ResultSetMetaData.class, (name, args) -> {
            if ("getColumnCount".equals(name)) {
                return 1;
            }
            if ("getColumnLabel".equals(name)) {
                return "ID";
            }
            return null;
        });
        ResultSet resultSet = proxy(ResultSet.class, (name, args) -> {
            if ("isClosed".equals(name)) {
                return closed.get();
            }
            if ("close".equals(name)) {
                closed.set(true);
                return null;
            }
            if ("next".equals(name)) {
                if (failNext) {
                    throw new SQLException("boom");
                }
                return !closed.get() && cursor.getAndIncrement() < rows;
            }
            if ("getMetaData".equals(name)) {
                return meta;
            }
            if ("getObject".equals(name)) {
                return "v" + cursor.get();
            }
            return null;
        });
        Statement statement = proxy(Statement.class, (name, args) -> {
            if ("close".equals(name)) {
                closes.incrementAndGet();
            }
            return null;
        });
        return new ResultSetWrapper(resultSet, statement);
    }

    private static <T> T proxy(Class<T> type, SqlCall call) {
        Object value = Proxy.newProxyInstance(
                type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> {
                    if ("equals".equals(method.getName())) {
                        return proxy == args[0];
                    }
                    if ("hashCode".equals(method.getName())) {
                        return System.identityHashCode(proxy);
                    }
                    if ("toString".equals(method.getName())) {
                        return type.getSimpleName();
                    }
                    Object returned = call.call(method.getName(), args);
                    if (returned != null || method.getReturnType() == Void.TYPE) {
                        return returned;
                    }
                    if (method.getReturnType() == boolean.class) {
                        return false;
                    }
                    if (method.getReturnType() == int.class) {
                        return 0;
                    }
                    if (method.getReturnType() == long.class) {
                        return 0L;
                    }
                    return null;
                });
        return type.cast(value);
    }

    @FunctionalInterface
    private interface SqlCall {

        Object call(String name, Object[] args) throws SQLException;
    }
}
