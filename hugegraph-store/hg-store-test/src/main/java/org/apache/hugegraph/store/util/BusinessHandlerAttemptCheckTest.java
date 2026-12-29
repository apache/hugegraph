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

package org.apache.hugegraph.store.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hugegraph.rocksdb.access.ScanIterator;
import org.apache.hugegraph.store.business.BusinessHandler;
import org.apache.hugegraph.store.business.BusinessHandlerImpl;
import org.apache.hugegraph.store.business.itrv2.BatchGetIterator;
import org.apache.hugegraph.store.business.itrv2.MultiListIterator;
import org.apache.hugegraph.store.grpc.query.DeDupOption;
import org.apache.hugegraph.store.query.QueryTypeParam;
import org.junit.Test;

/**
 * The attemptCheck overloads of BusinessHandler and BusinessHandlerImpl must
 * pass the check down to the id lookup, and the older overloads must keep
 * working by delegating to them with a no-op check.
 */
public class BusinessHandlerAttemptCheckTest {

    private static QueryTypeParam idParam(int id) {
        return QueryTypeParam.ofIdScanParam(new byte[]{(byte) id}, -1);
    }

    /**
     * A BusinessHandler whose only implementation is the interface default
     * methods; every abstract method is recorded and returns null.
     */
    private static BusinessHandler defaultMethodHandler(AtomicReference<String> delegated) {
        InvocationHandler invocationHandler = (proxy, method, args) -> {
            if (method.isDefault()) {
                return InvocationHandler.invokeDefault(proxy, method, args);
            }
            delegated.set(method.getName() + "/" + args.length);
            return null;
        };
        return (BusinessHandler) Proxy.newProxyInstance(
                BusinessHandler.class.getClassLoader(),
                new Class<?>[]{BusinessHandler.class}, invocationHandler);
    }

    @Test
    public void testInterfaceDefaultsDelegateToOlderOverloads() throws Exception {
        AtomicReference<String> delegated = new AtomicReference<>();
        BusinessHandler handler = defaultMethodHandler(delegated);

        assertNull(handler.scan("graph", "table", List.of(), DeDupOption.NONE, () -> {
        }));
        assertEquals("scan/4", delegated.get());

        assertNull(handler.scanIndex("graph", "table", List.of(), DeDupOption.NONE,
                                     false, false, false, 0, () -> {
        }));
        assertEquals("scanIndex/8", delegated.get());
    }

    @Test
    public void testScanDelegatesToAttemptCheckOverload() throws Exception {
        BusinessHandlerImpl handler = mock(BusinessHandlerImpl.class, CALLS_REAL_METHODS);
        List<QueryTypeParam> ids = List.of(idParam(1));

        ScanIterator withoutCheck = handler.scan("graph", "table", ids, DeDupOption.NONE);
        ScanIterator withCheck = handler.scan("graph", "table", ids, DeDupOption.NONE, () -> {
        });

        assertTrue(withoutCheck instanceof BatchGetIterator);
        assertTrue(withCheck instanceof BatchGetIterator);
    }

    @Test
    public void testScanIndexDelegatesToAttemptCheckOverload() throws Exception {
        BusinessHandlerImpl handler = mock(BusinessHandlerImpl.class, CALLS_REAL_METHODS);
        List<List<QueryTypeParam>> single = List.of(List.of(idParam(1)));
        List<List<QueryTypeParam>> multiple = List.of(List.of(idParam(1)), List.of(idParam(2)));

        ScanIterator withoutCheck = handler.scanIndex("graph", "table", single, DeDupOption.NONE,
                                                      false, false, false, 0);
        ScanIterator withCheck = handler.scanIndex("graph", "table", single, DeDupOption.NONE,
                                                   false, false, false, 0, () -> {
        });
        ScanIterator multipleIndexes = handler.scanIndex("graph", "table", multiple,
                                                         DeDupOption.NONE, false, false, false,
                                                         0, () -> {
        });

        assertTrue(withoutCheck instanceof BatchGetIterator);
        assertTrue(withCheck instanceof BatchGetIterator);
        assertTrue(multipleIndexes instanceof MultiListIterator);
    }

    @Test
    public void testIterationRunsTheAttemptCheck() throws Exception {
        BusinessHandlerImpl handler = mock(BusinessHandlerImpl.class, CALLS_REAL_METHODS);
        doReturn(null).when(handler).doGet(anyString(), anyInt(), anyString(), any());

        List<QueryTypeParam> ids = List.of(idParam(1), idParam(2));
        // a single primary key per index query: several ids would be intersected
        List<List<QueryTypeParam>> single = List.of(List.of(idParam(1)));

        // the older overloads pass a no-op check, the newer ones the given
        // check: reading the id lookup runs whichever one was handed down
        ScanIterator withoutCheck = handler.scan("graph", "table", ids, DeDupOption.NONE);
        assertFalse(withoutCheck.hasNext());

        AtomicInteger scanChecks = new AtomicInteger();
        ScanIterator withCheck = handler.scan("graph", "table", ids, DeDupOption.NONE,
                                              scanChecks::incrementAndGet);
        assertFalse(withCheck.hasNext());
        assertEquals(ids.size(), scanChecks.get());

        AtomicInteger indexChecks = new AtomicInteger();
        ScanIterator indexed = handler.scanIndex("graph", "table", single, DeDupOption.NONE,
                                                false, false, false, 0,
                                                indexChecks::incrementAndGet);
        assertFalse(indexed.hasNext());
        assertEquals(single.get(0).size(), indexChecks.get());
    }

    @Test
    public void testPreciseDedupScanUsesTheAttemptCheck() throws Exception {
        BusinessHandlerImpl handler = mock(BusinessHandlerImpl.class, CALLS_REAL_METHODS);
        doReturn(null).when(handler).doGet(anyString(), anyInt(), anyString(), any());
        doReturn(mock(ScanIterator.class)).when(handler).scan(anyString(), anyInt(), anyString(),
                                                              any(), any(), anyInt());

        QueryTypeParam range = QueryTypeParam.ofRangeScanParam(new byte[]{1}, new byte[]{9}, 0);
        List<QueryTypeParam> params = List.of(range, idParam(1));

        AtomicInteger checks = new AtomicInteger();
        ScanIterator iterator = handler.scan("graph", "table", params, DeDupOption.PRECISE_DEDUP,
                                             checks::incrementAndGet);

        assertNotNull(iterator);
        while (iterator.hasNext()) {
            iterator.next();
        }
        // PRECISE_DEDUP scans the params twice, and each id lookup runs the check
        assertEquals(2, checks.get());
    }
}
