/*
 * Copyright 2017 HugeGraph Authors
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership. The ASF
 * licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hugegraph.structure;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.serializer.BytesBuffer;
import org.apache.hugegraph.struct.schema.PropertyKey;
import org.apache.hugegraph.struct.schema.SchemaLabel;
import org.apache.hugegraph.type.GraphType;
import org.apache.hugegraph.type.Idfiable;
import org.apache.hugegraph.type.define.Cardinality;
import org.apache.hugegraph.type.define.HugeKeys;
import org.apache.hugegraph.util.CollectionUtil;
import org.apache.hugegraph.util.E;
import org.apache.hugegraph.util.InsertionOrderUtil;
import org.apache.hugegraph.util.Log;
import org.apache.hugegraph.util.collection.CollectionFactory;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.tuple.primitive.IntObjectPair;
import org.eclipse.collections.impl.map.mutable.primitive.IntObjectHashMap;
import org.slf4j.Logger;


public abstract class BaseElement implements GraphType, Idfiable, Serializable, Cloneable {

    private static final Logger LOG = Log.logger(BaseElement.class);

    private static final MutableIntObjectMap<BaseProperty<?>> EMPTY_MAP =
            new IntObjectHashMap<BaseProperty<?>>().asUnmodifiable();

    private static final int MAX_PROPERTIES = BytesBuffer.MAX_PROPERTIES;

    private MutableIntObjectMap<BaseProperty<?>> properties;
    // Clones share the properties and this lock, like the two rows of an edge
    private final byte[] propertiesLock = new byte[0];

    Id id;
    private SchemaLabel schemaLabel;
    long expiredTime; // TODO: move into properties to keep small object

    private boolean removed;
    private boolean fresh;
    private boolean propLoaded;
    private boolean defaultValueUpdated;

    public BaseElement() {
        this.properties = EMPTY_MAP;
        this.removed = false;
        this.fresh = false;
        this.propLoaded = true;
        this.defaultValueUpdated = false;
    }

    public void setProperties(MutableIntObjectMap<BaseProperty<?>> properties) {
        this.properties = properties;
    }

    public Id id(){
        return id;
    }

    public void id(Id id) {
        this.id = id;
    }

    public boolean removed() {
        return removed;
    }

    public void removed(boolean removed) {
        this.removed = removed;
    }

    public boolean fresh() {
        return fresh;
    }

    public void fresh(boolean fresh) {
        this.fresh = fresh;
    }

    public boolean propLoaded() {
        return propLoaded;
    }

    public void propLoaded(boolean propLoaded) {
        this.propLoaded = propLoaded;
    }

    public boolean defaultValueUpdated() {
        return defaultValueUpdated;
    }

    public void defaultValueUpdated(boolean defaultValueUpdated) {
        this.defaultValueUpdated = defaultValueUpdated;
    }
    public SchemaLabel schemaLabel() {
        return schemaLabel;
    }

    public void schemaLabel(SchemaLabel label) {
        this.schemaLabel = label;
    }
    public long expiredTime() {
        return expiredTime;
    }

    public void expiredTime(long expiredTime) {
        this.expiredTime = expiredTime;
    }

    public boolean hasTtl() {
        return this.schemaLabel.ttl() > 0L;
    }
    public boolean expired(long now) {
        boolean expired;
        SchemaLabel label = this.schemaLabel();
        if (label.ttl() == 0L) {
            // No ttl, not expired
            return false;
        }
        if (this.expiredTime() > 0L) {
            // Has ttl and set expiredTime properly
            expired = this.expiredTime() < now;
            LOG.debug("The element {} {} with expired time {} and now {}",
                    this, expired ? "expired" : "not expired",
                    this.expiredTime(), now);
            return expired;
        }
        // Has ttl, but failed to set expiredTime when insert
        LOG.error("The element {} should have positive expired time, " +
                        "but got {}! ttl is {} ttl start time is {}",
                this, this.expiredTime(), label.ttl(), label.ttlStartTimeName());
        if (SchemaLabel.NONE_ID.equals(label.ttlStartTime())) {
            // No ttlStartTime, can't decide whether timeout, treat not expired
            return false;
        }
        Date date = this.getPropertyValue(label.ttlStartTime());
        if (date == null) {
            // No ttlStartTime, can't decide whether timeout, treat not expired
            return false;
        }
        // Has ttlStartTime, re-calc expiredTime to decide whether timeout,
        long expiredTime = date.getTime() + label.ttl();
        expired = expiredTime < now;
        LOG.debug("The element {} {} with expired time {} and now {}",
                this, expired ? "expired" : "not expired",
                expiredTime, now);
        return expired;
    }

    public long ttl(long now) {
        if (this.expiredTime() == 0L || this.expiredTime() < now) {
            return 0L;
        }
        return this.expiredTime() - now;
    }
    protected <V> BaseProperty<V> newProperty(PropertyKey pkey, V val) {
        return new BaseProperty<>(pkey, val);
    }

    /**
     * Guards the properties, as an element in the cache is shared: a transaction
     * can read or write it while another one updates it.
     */
    public Object propertiesLock() {
        return this.propertiesLock;
    }

    public boolean hasProperty(Id key) {
        return this.properties.containsKey(intFromId(key));
    }

    public boolean hasProperties() {
        return this.properties.size() > 0;
    }


    public void setExpiredTimeIfNeeded(long now) {
        SchemaLabel label = this.schemaLabel();
        if (label.ttl() == 0L) {
            return;
        }

        if (SchemaLabel.NONE_ID.equals(label.ttlStartTime())) {
            this.expiredTime(now + label.ttl());
            return;
        }
        Date date = this.getPropertyValue(label.ttlStartTime());
        if (date == null) {
            this.expiredTime(now + label.ttl());
            return;
        }
        long expired = date.getTime() + label.ttl();
        E.checkArgument(expired > now,
                "The expired time '%s' of '%s' is prior to now: %s",
                new Date(expired), this, now);
        this.expiredTime(expired);
    }

    public void resetProperties() {
        this.properties = CollectionFactory.newIntObjectMap();
        this.propLoaded(true);
    }

    public <V> V getPropertyValue(Id key) {
        BaseProperty<?> prop = this.properties.get(intFromId(key));
        if (prop == null) {
            return null;
        }
        return (V) prop.value();
    }
    /**
     * Mutable storage for codecs and owning adapters. The empty map is materialized
     * per element before exposure; callers never receive the shared sentinel.
     * Direct changes update this container only, without engine transaction callbacks.
     */
    public MutableIntObjectMap<BaseProperty<?>> properties() {
        synchronized (this.propertiesLock) {
            if (this.properties == EMPTY_MAP) {
                this.properties = CollectionFactory.newIntObjectMap();
            }
            return this.properties;
        }
    }

    public void properties(MutableIntObjectMap<BaseProperty<?>> properties) {
        this.properties = properties;
    }
    public <V> BaseProperty<V> getProperty(Id key) {
        return (BaseProperty<V>) this.properties.get(intFromId(key));
    }

    private <V> BaseProperty<V> addProperty(PropertyKey pkey, V value,
                                            Supplier<Collection<V>> supplier,
            BiFunction<PropertyKey, Object, BaseProperty<?>> factory,
            BiConsumer<BaseProperty<?>, Runnable> afterMultiple) {
        assert pkey.cardinality().multiple();
        // The input can be the collection of a cached element, which changes below
        Collection<V> values;
        synchronized (value instanceof Collection ? value : this.propertiesLock) {
            values = pkey.cardinality() == Cardinality.SET ?
                     CollectionUtil.toSet(value) : CollectionUtil.toList(value);
        }
        // Check the values first, an invalid one must not leave an empty property
        values = pkey.validValueOrThrow(values);

        // Others may update a cached element too, so only take out the own values
        BaseProperty<Collection<V>> property;
        List<V> added = new ArrayList<>(values.size());
        Runnable undo;
        synchronized (this.propertiesLock) {
            property = this.getProperty(pkey.id());
            boolean created = property == null;
            if (created) {
                property = (BaseProperty<Collection<V>>) factory.apply(pkey, supplier.get());
            }
            undo = this.undoAdded(property, added, created);
            try {
                if (created) {
                    this.addProperty(property);
                }
                synchronized (property.value()) {
                    for (V v : values) {
                        if (property.value().add(v)) {
                            added.add(v);
                        }
                    }
                }
            } catch (Throwable e) {
                undo.run();
                throw e;
            }
        }
        try {
            afterMultiple.accept(property, undo);
        } catch (Throwable e) {
            undo.run();
            throw e;
        }

        // Any better ways?
        return (BaseProperty) property;
    }

    private <V> Runnable undoAdded(BaseProperty<Collection<V>> property, List<V> added,
                                   boolean created) {
        BaseProperty<?> updated = property;
        Id key = property.propertyKey().id();
        Collection<V> all = property.value();
        return () -> {
            synchronized (this.propertiesLock) {
                synchronized (all) {
                    added.forEach(v -> removeLast(all, v));
                }
                added.clear();
                if (created && all.isEmpty() && this.getProperty(key) == updated) {
                    this.removeProperty(key);
                }
            }
        };
    }

    private static <V> void removeLast(Collection<V> values, V value) {
        if (values instanceof List<V> list) {
            int index = list.lastIndexOf(value);
            if (index >= 0) {
                list.remove(index);
            }
        } else {
            values.remove(value);
        }
    }

    public <V> BaseProperty<V> addProperty(PropertyKey pkey, V value) {
        return this.addPropertyWithUndo(pkey, value, (key, val) -> this.newProperty(key, val),
                                        prop -> {}, (prop, undo) -> {});
    }

    /**
     * Single updates notify before replacement; collection updates notify afterwards.
     */
    public <V> BaseProperty<V> addProperty(
            PropertyKey pkey, V value,
            BiFunction<PropertyKey, Object, BaseProperty<?>> factory,
            Consumer<BaseProperty<?>> beforeSingle,
            Consumer<BaseProperty<?>> afterMultiple) {
        return this.addPropertyWithUndo(pkey, value, factory, beforeSingle,
                                        (prop, undo) -> afterMultiple.accept(prop));
    }

    /**
     * Like addProperty(), but collection updates notify with an action that takes
     * the added values out again.
     */
    @SuppressWarnings("unchecked")
    public <V> BaseProperty<V> addPropertyWithUndo(
            PropertyKey pkey, V value,
            BiFunction<PropertyKey, Object, BaseProperty<?>> factory,
            Consumer<BaseProperty<?>> beforeSingle,
            BiConsumer<BaseProperty<?>, Runnable> afterMultiple) {
        BaseProperty<V> prop;
        switch (pkey.cardinality()) {
            case SINGLE:
                prop = (BaseProperty<V>) factory.apply(pkey, value);
                beforeSingle.accept(prop);
                this.addProperty(prop);
                break;
            case SET:
                prop = this.addProperty(pkey, value, HashSet::new, factory, afterMultiple);
                break;
            case LIST:
                prop = this.addProperty(pkey, value, ArrayList::new, factory, afterMultiple);
                break;
            default:
                throw new AssertionError("Unknown property cardinality: " + pkey.cardinality());
        }
        return prop;
    }

    public <V> BaseProperty<?> addProperty(BaseProperty<V> prop) {
        synchronized (this.propertiesLock) {
            this.properties();
            PropertyKey pkey = prop.propertyKey();

            E.checkArgument(this.properties.containsKey(intFromId(pkey.id())) ||
                            this.properties.size() < MAX_PROPERTIES,
                    "Exceeded the maximum number of properties");
            return this.properties.put(intFromId(pkey.id()), prop);
        }
    }
    public Map<Id, BaseProperty<?>> getProperties() {
        synchronized (this.propertiesLock) {
            Map<Id, BaseProperty<?>> props = new HashMap<>();
            for (IntObjectPair<BaseProperty<?>> e : this.properties.keyValuesView()) {
                props.put(IdGenerator.of(e.getOne()), e.getTwo());
            }
            return props;
        }
    }

    public <V> BaseProperty<?> removeProperty(Id key) {
        synchronized (this.propertiesLock) {
            int propertyId = intFromId(key);
            if (this.properties == EMPTY_MAP) {
                return null;
            }
            return this.properties.remove(propertyId);
        }
    }

    /* a util may be should be moved to other place */
    public static int intFromId(Id id) {
        E.checkArgument(id instanceof IdGenerator.LongId,
                "Can't get number from %s(%s)", id, id.getClass());
        return ((IdGenerator.LongId) id).intValue();
    }

    public abstract Object sysprop(HugeKeys key);

    public Map<Id, Object> getPropertiesMap() {
        synchronized (this.propertiesLock) {
            Map<Id, Object> props = InsertionOrderUtil.newMap();
            for (IntObjectPair<BaseProperty<?>> e : this.properties.keyValuesView()) {
                props.put(IdGenerator.of(e.getOne()), e.getTwo().value());
            }
            return props;
        }
    }

    public int sizeOfProperties() {
        synchronized (this.propertiesLock) {
            return this.properties.size();
        }
    }

    public int sizeOfSubProperties() {
        synchronized (this.propertiesLock) {
            int size = 0;
            for (BaseProperty<?> p : this.properties.values()) {
                size++;
                if (p.propertyKey().cardinality() != Cardinality.SINGLE &&
                    p.value() instanceof Collection<?> values) {
                    size += values.size();
                }
            }
            return size;
        }
    }

    public void copyProperties(BaseElement source) {
        synchronized (source.propertiesLock) {
            this.properties = source.properties == EMPTY_MAP ? EMPTY_MAP :
                              CollectionFactory.newIntObjectMap(source.properties);
        }
        this.propLoaded(true);
    }

    public void updateDefaultValues(Function<Id, PropertyKey> keys) {
        if (this.fresh || this.defaultValueUpdated) {
            return;
        }
        this.defaultValueUpdated = true;
        for (Id id : this.schemaLabel().properties()) {
            if (!this.hasProperty(id)) {
                PropertyKey key = keys.apply(id);
                Object value = key.defaultValue();
                if (value != null) {
                    this.addProperty(newProperty(key, value));
                }
            }
        }
    }

    @Override
    public BaseElement clone() throws CloneNotSupportedException{
        return (BaseElement) super.clone();
    }
}
