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

package org.apache.hugegraph.pd.store;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.config.PDConfig;
import org.apache.hugegraph.pd.grpc.kv.TxnRequest;
import org.apache.hugegraph.pd.grpc.kv.TxnResponse;

public interface HgKVStore {

    void init(PDConfig config);

    void put(byte[] key, byte[] value) throws PDException;

    byte[] get(byte[] key) throws PDException;

    List<KV> scanPrefix(byte[] prefix) throws PDException;

    long remove(byte[] bytes) throws PDException;

    long removeByPrefix(byte[] bytes) throws PDException;

    void putWithTTL(byte[] key, byte[] value, long ttl) throws PDException;

    void putWithTTL(byte[] key, byte[] value, long ttl, TimeUnit timeUnit) throws PDException;

    byte[] getWithTTL(byte[] key) throws PDException;

    void removeWithTTL(byte[] key) throws PDException;

    List<byte[]> getListWithTTL(byte[] key) throws PDException;

    void clear() throws PDException;

    void saveSnapshot(String snapshotPath) throws PDException;

    void loadSnapshot(String snapshotPath) throws PDException;

    List<KV> scanRange(byte[] start, byte[] end);

    /**
     * Writes all entries in one atomic batch, in list order; a null value deletes the key
     */
    void writeBatch(List<KV> kvs) throws PDException;

    /**
     * Applies a KV TXN atomically, see {@link KvTxnApplier}
     */
    TxnResponse txn(TxnRequest request) throws PDException;

    void close();

    /**
     * Wait until a local read sees every write committed before the call. A store that
     * is not replicated has nothing to wait for.
     */
    default void waitReadIndex() throws PDException {
    }

    /**
     * {@link #waitReadIndex()} for reads that a write depends on. Returns the leader term
     * of the reads for the two methods below; -1 from a store that is not replicated.
     */
    default long waitReadIndexInTerm() throws PDException {
        waitReadIndex();
        return -1L;
    }

    /**
     * A put that is applied only while this node is still the leader of {@code term}, and
     * fails with NOT_LEADER otherwise: what was read in that term may be stale by then.
     */
    default void put(byte[] key, byte[] value, long term) throws PDException {
        put(key, value);
    }

    /**
     * A remove under the same condition
     */
    default long remove(byte[] key, long term) throws PDException {
        return remove(key);
    }
}
