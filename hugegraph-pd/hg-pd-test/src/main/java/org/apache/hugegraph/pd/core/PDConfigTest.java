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

package org.apache.hugegraph.pd.core;

import java.io.IOException;
import java.nio.file.Path;

import org.apache.hugegraph.pd.config.PDConfig;
import org.junit.Assert;
import org.junit.Test;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.FileSystemResource;

public class PDConfigTest {

    @Test
    public void testShippedTemplateParsesAndKeepsDiscoveryDefault() throws IOException {
        Path path = Path.of("..", "hg-pd-dist", "src", "assembly", "static", "conf",
                            "application.yml.template");
        FileSystemResource template = new FileSystemResource(path);
        PropertySource<?> config = new YamlPropertySourceLoader()
                .load("shipped-pd-config", template).get(0);

        Assert.assertEquals(3, config.getProperty("discovery.heartbeat-try-count"));
    }

    @Test
    public void testStandaloneDefaults() {
        PDConfig config = new PDConfig();
        PDConfig.Partition partition = config.new Partition();

        Assert.assertEquals(1, config.getInitialStoreCount());
        Assert.assertEquals(1, partition.getShardCount());
        Assert.assertEquals(0, config.getMinStoreCount());
    }

    @Test
    public void testToStringDoesNotExposeSecretKey() {
        PDConfig config = new PDConfig();
        config.setClusterId(123L);
        config.setDataPath("pd-test-data");
        config.setInitialStoreList("");
        config.setSecretKey("secret-value-that-must-not-appear");

        String text = config.toString();

        Assert.assertEquals("secret-value-that-must-not-appear",
                            config.getSecretKey());
        Assert.assertFalse(text.contains("secret-value-that-must-not-appear"));
        Assert.assertFalse(text.contains("secretKey"));
        Assert.assertTrue(text.contains("clusterId=123"));
        Assert.assertTrue(text.contains("dataPath=pd-test-data"));
    }
}
