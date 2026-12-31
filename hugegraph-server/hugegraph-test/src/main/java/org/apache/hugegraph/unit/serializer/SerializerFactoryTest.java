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

package org.apache.hugegraph.unit.serializer;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.StandardHugeGraph;
import org.apache.hugegraph.backend.serializer.AbstractSerializer;
import org.apache.hugegraph.backend.serializer.BinaryScatterSerializer;
import org.apache.hugegraph.backend.serializer.BinarySerializer;
import org.apache.hugegraph.backend.serializer.SerializerFactory;
import org.apache.hugegraph.backend.serializer.TextSerializer;
import org.apache.hugegraph.backend.store.BackendStoreProvider;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.exception.BackendException;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.hugegraph.unit.FakeObjects;
import org.junit.Test;
import org.mockito.Mockito;

public class SerializerFactoryTest extends BaseUnitTest {

    @Test
    public void testSerializer() {
        HugeConfig config = FakeObjects.newConfig();
        AbstractSerializer serializer = SerializerFactory.serializer(config, "text");
        Assert.assertEquals(TextSerializer.class, serializer.getClass());

        serializer = SerializerFactory.serializer(config, "binary");
        Assert.assertEquals(BinarySerializer.class, serializer.getClass());

        serializer = SerializerFactory.serializer(config, "binaryscatter");
        Assert.assertEquals(BinaryScatterSerializer.class,
                            serializer.getClass());

        Assert.assertThrows(BackendException.class, () -> {
            SerializerFactory.serializer(config, "invalid");
        }, e -> {
            Assert.assertContains("Not exists serializer:", e.getMessage());
        });
    }

    /** The backend chooses: hstore and rocksdb are binary-only, memory is text, an override is legal elsewhere. */
    @Test
    public void testSerializerNameComesFromTheBackend() {
        HugeConfig config = FakeObjects.newConfig();
        BackendStoreProvider binaryOnly = provider("hstore", "binary", false);
        Assert.assertEquals("binary", StandardHugeGraph.serializerName(config, binaryOnly, "g"));
        config.setProperty(CoreOptions.SERIALIZER.name(), "binary");
        Assert.assertEquals("binary", StandardHugeGraph.serializerName(config, binaryOnly, "g"));
        config.setProperty(CoreOptions.SERIALIZER.name(), "text");
        Assert.assertThrows(HugeException.class, () -> {
            StandardHugeGraph.serializerName(config, binaryOnly, "smoketext");
        }, e -> {
            Assert.assertContains("hstore backend requires serializer=binary, but got 'text'", e.getMessage());
            Assert.assertContains("smoketext", e.getMessage());
        });
        HugeConfig memory = FakeObjects.newConfig();
        BackendStoreProvider text = provider("memory", "text", false);
        Assert.assertEquals("text", StandardHugeGraph.serializerName(memory, text, "g"));
        BackendStoreProvider lenient = provider("custom", "binary", true);
        memory.setProperty(CoreOptions.SERIALIZER.name(), "text");
        Assert.assertEquals("text", StandardHugeGraph.serializerName(memory, lenient, "g"));
    }

    @Test
    public void testProviderWithoutSerializerOverridesKeepsLegacySelection() {
        BackendStoreProvider plugin = Mockito.mock(BackendStoreProvider.class,
                                                  Mockito.CALLS_REAL_METHODS);
        HugeConfig config = FakeObjects.newConfig();
        Assert.assertEquals("text", StandardHugeGraph.serializerName(config, plugin, "g"));

        config.setProperty(CoreOptions.SERIALIZER.name(), "plugin_serializer");
        Assert.assertEquals("plugin_serializer",
                            StandardHugeGraph.serializerName(config, plugin, "g"));
    }

    private static BackendStoreProvider provider(String type, String serializer, boolean lenient) {
        BackendStoreProvider p = org.mockito.Mockito.mock(BackendStoreProvider.class);
        org.mockito.Mockito.doReturn(type).when(p).type();
        org.mockito.Mockito.doReturn(serializer).when(p).serializerName();
        org.mockito.Mockito.doReturn(lenient).when(p).acceptsOtherSerializer();
        return p;
    }

    @Test
    public void testSerializerAcrossLocales() {
        HugeConfig config = FakeObjects.newConfig();
        assertAcrossLocales(() -> {
            Assert.assertEquals(BinarySerializer.class,
                                SerializerFactory.serializer(config, "BINARY").getClass());
            Assert.assertEquals(BinaryScatterSerializer.class,
                                SerializerFactory.serializer(config, "BINARYSCATTER").getClass());
            Assert.assertEquals(TextSerializer.class,
                                SerializerFactory.serializer(config, "TEXT").getClass());
        });
    }

    private static void assertAcrossLocales(Runnable assertions) {
        Locale original = Locale.getDefault();
        Locale display = Locale.getDefault(Locale.Category.DISPLAY);
        Locale format = Locale.getDefault(Locale.Category.FORMAT);
        try {
            Locale.setDefault(Locale.ROOT);
            assertions.run();
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            assertions.run();
        } finally {
            Locale.setDefault(original);
            Locale.setDefault(Locale.Category.DISPLAY, display);
            Locale.setDefault(Locale.Category.FORMAT, format);
        }
    }

    @Test
    public void testRegister() {
        HugeConfig config = FakeObjects.newConfig();
        SerializerFactory.register("fake", FakeSerializer.class.getName());
        Assert.assertEquals(FakeSerializer.class,
                            SerializerFactory.serializer(config, "fake").getClass());

        // Identical registration is idempotent
        SerializerFactory.register("fake", FakeSerializer.class.getName());
        Assert.assertEquals(FakeSerializer.class,
                            SerializerFactory.serializer(config, "fake").getClass());

        Assert.assertThrows(BackendException.class, () -> {
            // conflict
            SerializerFactory.register("fake", TextSerializer.class.getName());
        }, e -> {
            Assert.assertContains("Exists serializer:", e.getMessage());
        });

        Assert.assertThrows(BackendException.class, () -> {
            // invalid class
            SerializerFactory.register("fake", "org.apache.hugegraph.Invalid");
        }, e -> {
            Assert.assertContains("Invalid class:", e.getMessage());
        });

        Assert.assertThrows(BackendException.class, () -> {
            // subclass
            SerializerFactory.register("fake", "org.apache.hugegraph.HugeGraph");
        }, e -> {
            Assert.assertContains("Class is not a subclass of class",
                                  e.getMessage());
        });
    }

    @Test
    public void testRegisterConcurrently() throws Exception {
        String name = "concurrent-serializer-" + System.nanoTime();
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            List<Future<Class<?>>> registrations = List.of(
                    executor.submit(() -> {
                        ready.countDown();
                        start.await();
                        SerializerFactory.register(
                                name, FakeSerializer.class.getName());
                        return FakeSerializer.class;
                    }),
                    executor.submit(() -> {
                        ready.countDown();
                        start.await();
                        SerializerFactory.register(
                                name, TextSerializer.class.getName());
                        return TextSerializer.class;
                    }));

            Assert.assertTrue(ready.await(5L, TimeUnit.SECONDS));
            start.countDown();

            int successes = 0;
            int conflicts = 0;
            Class<?> registered = null;
            for (Future<Class<?>> registration : registrations) {
                try {
                    registered = registration.get(5L, TimeUnit.SECONDS);
                    successes++;
                } catch (ExecutionException e) {
                    Assert.assertInstanceOf(BackendException.class,
                                            e.getCause());
                    Assert.assertContains("Exists serializer:",
                                          e.getCause().getMessage());
                    conflicts++;
                }
            }

            Assert.assertEquals(1, successes);
            Assert.assertEquals(1, conflicts);
            Assert.assertNotNull(registered);

            SerializerFactory.register(name, registered.getName());
            HugeConfig config = FakeObjects.newConfig();
            Assert.assertEquals(
                    registered,
                    SerializerFactory.serializer(config, name).getClass());
        } finally {
            start.countDown();
            executor.shutdownNow();
        }
    }

    public static class FakeSerializer extends BinarySerializer {

        public FakeSerializer(HugeConfig config) {
            super(config);
        }

        public FakeSerializer() {
            super(true, true, false);
        }
    }
}
