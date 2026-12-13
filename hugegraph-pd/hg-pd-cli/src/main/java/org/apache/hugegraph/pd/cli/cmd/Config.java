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

package org.apache.hugegraph.pd.cli.cmd;

import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.Metapb;

public class Config extends Command {

    private static final String SHARD_COUNT = "shardCount";

    public Config(String pd) {
        super(pd);
    }

    @Override
    public void action(String[] params) throws PDException {
        if (params == null || params.length < 1 || params[0] == null ||
            params[0].trim().isEmpty()) {
            System.err.println("Usage: config <key>[=<value>] (keys: " + SHARD_COUNT + ")");
            return;
        }

        String[] pair = params[0].split("=", 2);
        String key = pair[0].trim();
        if (!SHARD_COUNT.equals(key)) {
            throw new IllegalArgumentException("Unknown key: " + key + " (supported: " +
                                               SHARD_COUNT + ")");
        }
        if (pair.length == 1) {
            int shardCount = this.pdClient.getPDConfig().getShardCount();
            System.out.println("Get config " + key + "=" + shardCount);
            return;
        }

        String value = pair[1].trim();
        int shardCount;
        try {
            shardCount = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer for " + key + ": " + value, e);
        }
        Metapb.PDConfig config = Metapb.PDConfig.newBuilder().setShardCount(shardCount).build();
        this.pdClient.setPDConfig(config);
        System.out.println("Set config " + key + "=" + value);
    }
}
