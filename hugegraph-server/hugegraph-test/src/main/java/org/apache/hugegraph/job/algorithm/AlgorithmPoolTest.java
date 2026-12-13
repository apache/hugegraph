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

package org.apache.hugegraph.job.algorithm;

import java.util.Map;

import org.apache.hugegraph.job.AlgorithmJob;
import org.apache.hugegraph.job.algorithm.cent.BetweennessCentralityAlgorithmV2;
import org.apache.hugegraph.job.algorithm.cent.ClosenessCentralityAlgorithmV2;
import org.apache.hugegraph.job.algorithm.cent.StressCentralityAlgorithmV2;
import org.apache.hugegraph.job.algorithm.comm.TriangleCountAlgorithm;
import org.apache.hugegraph.testutil.Assert;
import org.junit.Test;

public class AlgorithmPoolTest {

    @Test
    public void testBuiltInAlgorithmsKeepTheirActiveImplementations() {
        AlgorithmPool pool = AlgorithmPool.instance();

        Assert.assertEquals(StressCentralityAlgorithmV2.class,
                            pool.get("stress_centrality").getClass());
        Assert.assertEquals(BetweennessCentralityAlgorithmV2.class,
                            pool.get("betweenness_centrality").getClass());
        Assert.assertEquals(ClosenessCentralityAlgorithmV2.class,
                            pool.get("closeness_centrality").getClass());
        Assert.assertTrue(AlgorithmJob.check(TriangleCountAlgorithm.ALGO_NAME, Map.of()));
    }
}
