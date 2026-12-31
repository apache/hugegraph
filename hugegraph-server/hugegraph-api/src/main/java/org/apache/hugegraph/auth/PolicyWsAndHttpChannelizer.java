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

package org.apache.hugegraph.auth;

import org.apache.hugegraph.server.HttpGremlinRequestHandler;
import org.apache.hugegraph.server.HugeGraphWsAndHttpChannelizer;

import io.netty.channel.ChannelPipeline;

public final class PolicyWsAndHttpChannelizer extends HugeGraphWsAndHttpChannelizer {

    @Override
    protected HttpGremlinRequestHandler httpHandler() {
        return new PolicyHttpGremlinEndpointHandler(this.serializers, this.gremlinExecutor,
                                                    this.graphManager, this.settings);
    }

    @Override
    public void finalize(ChannelPipeline pipeline) {
        super.finalize(pipeline);
        pipeline.addBefore(PIPELINE_OP_SELECTOR, "hugegraph-script-policy",
                           new ScriptRequestGuard(this.settings.evaluationTimeout, this.graphManager, this.settings));
    }
}
