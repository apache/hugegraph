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

package org.apache.hugegraph.security.script;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/** Read-only Store filter data, with no reference to the backing element. */
public final class ScriptElementView {

    private final String id;
    private final String label;
    private final Map<String, Object> properties;
    private final Map<Long, String> propertyNames;
    private final Set<String> unsupportedProperties;

    public ScriptElementView(String id, String label, Map<String, Object> properties) {
        this(id, label, properties, Collections.emptyMap());
    }

    public ScriptElementView(String id, String label, Map<String, Object> properties, Map<Long, String> propertyNames) {
        this.propertyNames = Map.copyOf(propertyNames);
        this.id = id;
        this.label = label;
        Map<String, Object> visible = new LinkedHashMap<>();
        Set<String> unsupported = new LinkedHashSet<>();
        properties.forEach((key, value) -> {
            try {
                visible.put(key, ScriptBindings.storedData(value));
            } catch (ScriptBindings.UnsupportedStoredValue ignored) {
                // Remember the key only. The backing object never reaches the script.
                unsupported.add(key);
            }
        });
        this.properties = Collections.unmodifiableMap(visible);
        this.unsupportedProperties = Collections.unmodifiableSet(unsupported);
    }

    public String id() {
        return this.id;
    }

    public String label() {
        return this.label;
    }

    public Object property(String key) {
        if (this.unsupportedProperties.contains(key)) {
            throw new IllegalArgumentException("SCRIPT_BINDING_DENIED: unsupported stored property");
        }
        return this.properties.get(key);
    }

    public Object getPropertyValue(String key) {
        return this.property(key);
    }

    public Object getPropertyValue(long key) {
        return this.property(this.propertyNames.get(key));
    }

    public PropertyValue getProperty(String key) {
        return this.hasProperty(key) ? new PropertyValue(this.property(key)) : null;
    }

    public PropertyValue getProperty(long key) {
        return this.getProperty(this.propertyNames.get(key));
    }

    public boolean hasProperty(String key) {
        return this.properties.containsKey(key) || this.unsupportedProperties.contains(key);
    }

    public boolean hasProperty(long key) {
        return this.hasProperty(this.propertyNames.get(key));
    }

    public static final class PropertyValue {

        private final Object value;

        private PropertyValue(Object value) {
            this.value = value;
        }

        public Object value() {
            return this.value;
        }
    }

    public Map<String, Object> properties() {
        return this.properties;
    }
}
