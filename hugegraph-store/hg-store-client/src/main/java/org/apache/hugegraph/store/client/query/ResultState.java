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

package org.apache.hugegraph.store.client.query;

/**
 * |---(has more result) --> IDLE
 * |
 * IDLE --(send req)--> WAITING --(onNext)--> INNER_BUSY |---(onCompleted)--> FINISHED
 * |
 * |---(error)----> ERROR
 * |
 * |---(processing)-> BUSY (ERROR)
 */
public enum ResultState {
    // Initialized and ready for new data
    IDLE,
    // The state of having sent data and awaiting the server's response
    WAITING,
    // Reading state
    INNER_BUSY,
    // No more data
    FINISHED,
    // Error
    ERROR;

    private String message;

    /**
     * @deprecated Only for compatibility with legacy state watchers. This message is shared.
     */
    @Deprecated
    public String getMessage() {
        return message;
    }

    /**
     * @deprecated Pass a response-specific error extractor to {@link CommonKvStreamObserver}.
     */
    @Deprecated
    public ResultState setMessage(String message) {
        this.message = message;
        return this;
    }
}
