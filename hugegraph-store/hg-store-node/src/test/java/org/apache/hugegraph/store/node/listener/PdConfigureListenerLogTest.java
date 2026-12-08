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

package org.apache.hugegraph.store.node.listener;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.apache.hugegraph.pd.client.KvClient;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.kv.KResponse;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;
import org.springframework.core.env.MutablePropertySources;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;

public class PdConfigureListenerLogTest {

    private final List<LogEvent> events = new ArrayList<>();
    private final Logger logger = (Logger) LogManager.getLogger(PdConfigureListener.class);
    private final AbstractAppender appender = new AbstractAppender(
            "pd-config-log-test", null, null, true, Property.EMPTY_ARRAY) {
        @Override
        public void append(LogEvent event) {
            PdConfigureListenerLogTest.this.events.add(event.toImmutable());
        }
    };
    private Level previousLevel;

    @BeforeEach
    public void captureLogs() {
        this.previousLevel = this.logger.getLevel();
        this.appender.start();
        this.logger.addAppender(this.appender);
        this.logger.setLevel(Level.INFO);
    }

    @AfterEach
    public void restoreLogging() {
        this.logger.removeAppender(this.appender);
        this.logger.setLevel(this.previousLevel);
        this.appender.stop();
    }

    @Test
    public void testLogsConfigUpdateContextWithoutPropertyValues(@TempDir Path directory) throws Exception {
        String value = "demo-widget";
        String config = "display-label: " + value + "\n";
        Path file = directory.resolve("application-pd.yml");
        PdConfigureListener listener = newListener(file);
        MutablePropertySources sources = new MutablePropertySources();
        Assertions.assertTrue(updateConfig(listener, sources, configClient(), config));

        List<String> messages = this.events.stream()
                                           .map(event -> event.getMessage().getFormattedMessage())
                                           .toList();
        Assertions.assertEquals(config, Files.readString(file));
        Assertions.assertEquals(value, sources.get("pd-config").getProperty("display-label"));
        Assertions.assertTrue(messages.contains("Updating application-pd.yml from PD, timestamp=17, propertyCount=1"));
        Assertions.assertFalse(messages.stream().anyMatch(message -> message.contains(value)));
    }

    @Test
    public void testLogsPdFailureAtInitialRead(@TempDir Path directory) throws Exception {
        PdConfigureListener listener = newListener(directory.resolve("application-pd.yml"));
        initializeWithReadFailure(listener, new PDException(7, "Example PD failure"));

        Assertions.assertEquals(1, this.events.size());
        assertErrorContext(this.events.get(0),
                           "Failed to read initial configuration from PD for Store, " +
                           "errorType=PDException, pdErrorCode=7, causeType=none, grpcStatus=none");
    }

    @Test
    public void testDistinguishesPdReadFailuresByImmediateCause(@TempDir Path directory)
            throws Exception {
        PdConfigureListener listener = newListener(directory.resolve("application-pd.yml"));
        PDException transport = new PDException(7, "private endpoint",
                                                new IOException("private transport details"));
        transport.setStackTrace(new StackTraceElement[]{
                new StackTraceElement("private.class", "privateMethod", "/private/file", 17)
        });
        initializeWithReadFailure(listener, transport);
        initializeWithReadFailure(listener, new PDException(
                7, "private configuration",
                Status.UNAVAILABLE.withDescription("private status")
                                  .withCause(new IllegalStateException("private cause"))
                                  .asRuntimeException()));
        initializeWithReadFailure(listener, new PDException(
                7, "private timeout",
                Status.DEADLINE_EXCEEDED.withDescription("private deadline").asRuntimeException()));

        Assertions.assertEquals(3, this.events.size());
        String prefix = "Failed to read initial configuration from PD for Store, " +
                        "errorType=PDException, pdErrorCode=7, causeType=";
        String grpcCause = StatusRuntimeException.class.getName();
        assertErrorContext(this.events.get(0), prefix + IOException.class.getName() + ", grpcStatus=none");
        assertErrorContext(this.events.get(1), prefix + grpcCause + ", grpcStatus=UNAVAILABLE");
        assertErrorContext(this.events.get(2), prefix + grpcCause + ", grpcStatus=DEADLINE_EXCEEDED");
    }

    @Test
    public void testLogsFailureAtConfigParse(@TempDir Path directory) throws Exception {
        Path file = directory.resolve("application-pd.yml");
        PdConfigureListener listener = newListener(file);
        String incompleteYaml = "display-label: [private-config-value";
        MutablePropertySources sources = new MutablePropertySources();

        Assertions.assertFalse(updateConfig(listener, sources, configClient(), incompleteYaml));
        Assertions.assertEquals(1, this.events.size());
        assertErrorContext(this.events.get(0),
                           "Failed to parse PD configuration for Store, " +
                           "errorType=ParserException, causeType=none, grpcStatus=none");
        Assertions.assertFalse(Files.exists(file));
        Assertions.assertNull(sources.get("pd-config"));
    }

    @Test
    public void testLogsFailureAtLocalConfigWrite(@TempDir Path directory) throws Exception {
        Path parentFile = Files.createFile(directory.resolve("file-instead-of-directory"));
        PdConfigureListener listener = newListener(parentFile.resolve("application-pd.yml"));
        MutablePropertySources sources = new MutablePropertySources();

        Assertions.assertFalse(updateConfig(listener, sources, configClient(), "display-label: sample\n"));
        List<LogEvent> errors = this.events.stream()
                                          .filter(event -> event.getLevel() == Level.ERROR)
                                          .toList();
        Assertions.assertEquals(1, errors.size());
        LogEvent failure = errors.get(0);
        Assertions.assertTrue(failure.getMessage().getFormattedMessage().matches(
                "Failed to write PD configuration locally for Store, " +
                "errorType=\\w+, causeType=[\\w.$]+, grpcStatus=none"));
        Assertions.assertNull(failure.getThrown());
        Assertions.assertNull(sources.get("pd-config"));
    }

    private static void initializeWithReadFailure(PdConfigureListener listener, PDException failure)
            throws Exception {
        KvClient<?> client = Mockito.mock(KvClient.class);
        Mockito.when(client.scanPrefix("S:")).thenAnswer(invocation -> {
            throw failure;
        });
        Method initialize = PdConfigureListener.class.getDeclaredMethod(
                "initializeConfiguration", MutablePropertySources.class, KvClient.class);
        initialize.setAccessible(true);
        initialize.invoke(listener, new MutablePropertySources(), client);
    }

    private static PdConfigureListener newListener(Path file) throws ReflectiveOperationException {
        PdConfigureListener listener = new PdConfigureListener();
        Field pdConfigFile = PdConfigureListener.class.getDeclaredField("pdConfFile");
        pdConfigFile.setAccessible(true);
        pdConfigFile.set(listener, file.toFile());
        return listener;
    }

    private static KvClient<?> configClient() throws PDException {
        KvClient<?> client = Mockito.mock(KvClient.class);
        Mockito.when(client.get("S:Timestamp"))
               .thenReturn(KResponse.newBuilder().setValue("17").build());
        return client;
    }

    private static boolean updateConfig(PdConfigureListener listener, MutablePropertySources sources,
                                        KvClient<?> client, String config) throws ReflectiveOperationException {
        Method update = PdConfigureListener.class.getDeclaredMethod(
                "updatePdConfig", MutablePropertySources.class, KvClient.class, String.class);
        update.setAccessible(true);
        return (boolean) update.invoke(listener, sources, client, config);
    }

    private static void assertErrorContext(LogEvent event, String message) {
        Assertions.assertEquals(Level.ERROR, event.getLevel());
        Assertions.assertEquals(message, event.getMessage().getFormattedMessage());
        Assertions.assertNull(event.getThrown());
    }
}
