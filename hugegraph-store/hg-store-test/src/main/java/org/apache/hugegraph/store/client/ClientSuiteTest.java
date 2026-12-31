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

package org.apache.hugegraph.store.client;

import org.apache.hugegraph.store.client.grpc.AbstractGrpcClientErrorTest;
import org.apache.hugegraph.store.client.grpc.AbstractGrpcClientTest;
import org.apache.hugegraph.store.client.grpc.KvPageScannerTest;
import org.apache.hugegraph.store.client.grpc.NotifyingExecutorTest;
import org.apache.hugegraph.store.client.query.CommonKvStreamObserverTest;
import org.apache.hugegraph.store.client.query.KvStreamTypeTest;
import org.apache.hugegraph.store.client.query.MultiStreamIteratorTest;
import org.apache.hugegraph.store.client.query.StoreQueryDecodeTest;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;

/**
 * Entry point of the {@code store-client-test} profile. Cluster-dependent tests are deliberately
 * excluded.
 */
@RunWith(Suite.class)
@Suite.SuiteClasses({
        AbstractGrpcClientTest.class,
        AbstractGrpcClientErrorTest.class,
        NodeTxExecutorTest.class,
        KvPageScannerTest.class,
        NotifyingExecutorTest.class,
        NodeTxSessionProxyTest.class,
        OrderedKvIteratorTest.class,
        CommonKvStreamObserverTest.class,
        KvStreamTypeTest.class,
        MultiStreamIteratorTest.class,
        StoreQueryDecodeTest.class,
        HgAssertTest.class,
        HgBufferProxyTest.class
})
public class ClientSuiteTest {
}
