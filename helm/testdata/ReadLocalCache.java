// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import java.nio.file.Path;
import java.util.List;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.configuration2.builder.FileBasedConfigurationBuilder;
import org.apache.commons.configuration2.builder.fluent.Parameters;

/** Test-only readback through the same Commons parser as HugeConfig. */
public final class ReadLocalCache {
    private ReadLocalCache() {
    }

    public static void main(String[] arguments) throws Exception {
        Parameters parameters = new Parameters();
        PropertiesConfiguration properties =
                new FileBasedConfigurationBuilder<>(PropertiesConfiguration.class)
                .configure(parameters.properties().setFile(Path.of(arguments[0]).toFile()))
                .getConfiguration();
        List<String> keys = List.of("graphs", "vertex.cache_capacity",
                                    "edge.cache_capacity", "other");
        for (String key : keys) {
            Object value = properties.getProperty(key);
            if (value != null && !(value instanceof String)) {
                throw new IllegalStateException(key + " is not a scalar");
            }
            System.out.println(key + "=" + (value == null ? "" : value));
        }
    }
}
