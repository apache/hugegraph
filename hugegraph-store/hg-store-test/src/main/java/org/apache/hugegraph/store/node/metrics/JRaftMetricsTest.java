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

package org.apache.hugegraph.store.node.metrics;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import com.codahale.metrics.Clock;
import com.codahale.metrics.Meter;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

public class JRaftMetricsTest {

    @Test
    public void testMeterExportsCountAndDistinctRatesWithExistingTags() {
        ManualClock clock = new ManualClock();
        Meter meter = new Meter(clock);
        meter.mark(100);
        clock.advanceSeconds(10);
        meter.mark(40);
        clock.advanceSeconds(15);

        // A burst and decay at different times distinguish all four rates.
        assertNotEquals(meter.getOneMinuteRate(), meter.getFiveMinuteRate(), 0.0);
        assertNotEquals(meter.getFiveMinuteRate(), meter.getFifteenMinuteRate(), 0.0);
        assertNotEquals(meter.getFifteenMinuteRate(), meter.getMeanRate(), 0.0);

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        JRaftMetrics.registerMeter(registry, "test-group", "test-meter", meter);

        assertEquals(140.0, registry.get("jraft.test-meter.count")
                                    .tags("group", "test-group", "handle", "data")
                                    .gauge().value(), 0.0);
        assertEquals(meter.getOneMinuteRate(), rate(registry, "1m"), 0.0);
        assertEquals(meter.getFiveMinuteRate(), rate(registry, "5m"), 0.0);
        assertEquals(meter.getFifteenMinuteRate(), rate(registry, "15m"), 0.0);
        assertEquals(meter.getMeanRate(), rate(registry, "mean"), 0.0);
    }

    private static double rate(SimpleMeterRegistry registry, String window) {
        return registry.get("jraft.test-meter.rate")
                       .tags("group", "test-group", "handle", "data", "rate", window)
                       .gauge().value();
    }

    private static class ManualClock extends Clock {

        private long tick;

        @Override
        public long getTick() {
            return this.tick;
        }

        void advanceSeconds(long seconds) {
            this.tick += TimeUnit.SECONDS.toNanos(seconds);
        }
    }
}
