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

import java.util.List;
import java.util.function.Supplier;

import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.meta.base.DBSessionBuilder;
import org.apache.hugegraph.store.meta.base.PartitionMetaStore;

import com.google.protobuf.Parser;

public class PartitionMetaStoreWrapper {

    private final Supplier<DBSessionBuilder> sessionBuilder;

    public PartitionMetaStoreWrapper() {
        this(() -> HgStoreEngine.getInstance().getBusinessHandler());
    }

    PartitionMetaStoreWrapper(Supplier<DBSessionBuilder> sessionBuilder) {
        this.sessionBuilder = sessionBuilder;
    }

    public void put(int partitionId, byte[] key, byte[] value) {
        this.store(partitionId).put(key, value);
    }

    public <T> T get(int partitionId, byte[] key, Parser<T> parser) {
        return this.store(partitionId).get(parser, key);
    }

    public byte[] get(int partitionId, byte[] key) {
        return this.store(partitionId).get(key);
    }

    public void delete(int partitionId, byte[] key) {
        this.store(partitionId).delete(key);
    }

    public <T> List<T> scan(int partitionId, Parser<T> parser, byte[] prefix) {
        return this.store(partitionId).scan(parser, prefix);
    }

    public void close(int partitionId) {
        this.sessionBuilder.get().getSession(partitionId).close();
    }

    private PartitionMetaStore store(int partitionId) {
        return new PartitionMetaStore(this.sessionBuilder.get(), partitionId);
    }
}
