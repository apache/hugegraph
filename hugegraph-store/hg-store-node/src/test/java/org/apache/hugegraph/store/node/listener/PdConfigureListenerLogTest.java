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
        PdConfigureListener listener = new PdConfigureListener();
        Field pdConfigFile = PdConfigureListener.class.getDeclaredField("pdConfFile");
        pdConfigFile.setAccessible(true);
        pdConfigFile.set(listener, file.toFile());
        KvClient<?> client = Mockito.mock(KvClient.class);
        Mockito.when(client.get("S:Timestamp"))
               .thenReturn(KResponse.newBuilder().setValue("17").build());
        MutablePropertySources sources = new MutablePropertySources();

        Method update = PdConfigureListener.class.getDeclaredMethod(
                "updatePdConfig", MutablePropertySources.class, KvClient.class, String.class);
        update.setAccessible(true);
        update.invoke(listener, sources, client, config);

        List<String> messages = this.events.stream()
                                           .map(event -> event.getMessage().getFormattedMessage())
                                           .toList();
        Assertions.assertEquals(config, Files.readString(file));
        Assertions.assertEquals(value, sources.get("pd-config").getProperty("display-label"));
        Assertions.assertTrue(messages.contains("Updating application-pd.yml from PD, timestamp=17, propertyCount=1"));
        Assertions.assertFalse(messages.stream().anyMatch(message -> message.contains(value)));
    }

    @Test
    public void testLogsSyncFailureContextAndPdCode() throws Exception {
        Method logFailure = PdConfigureListener.class.getDeclaredMethod("logSyncFailure",
                                                                       String.class, Exception.class);
        logFailure.setAccessible(true);
        logFailure.invoke(null, "initialize configuration sync", new PDException(7, "Example PD failure"));
        logFailure.invoke(null, "apply configuration update", new IllegalStateException("Example update failure"));

        Assertions.assertEquals(2, this.events.size());
        assertErrorContext(this.events.get(0),
                           "Failed to initialize configuration sync for Store, errorType=PDException, pdErrorCode=7");
        assertErrorContext(this.events.get(1),
                           "Failed to apply configuration update for Store, errorType=IllegalStateException");
    }

    private static void assertErrorContext(LogEvent event, String message) {
        Assertions.assertEquals(Level.ERROR, event.getLevel());
        Assertions.assertEquals(message, event.getMessage().getFormattedMessage());
        Assertions.assertNull(event.getThrown());
    }
}
