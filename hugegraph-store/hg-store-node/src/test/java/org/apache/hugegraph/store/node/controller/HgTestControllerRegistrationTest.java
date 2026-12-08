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

package org.apache.hugegraph.store.node.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.Map;

import org.apache.hugegraph.store.node.grpc.HgStoreNodeService;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;
import org.springframework.core.env.MapPropertySource;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

public class HgTestControllerRegistrationTest {

    private static final String ENABLED = "app.debug-rest.enabled";

    @Test
    public void testDebugControllerIsAbsentByDefault() {
        assertControllerAbsent(Map.of());
    }

    @Test
    public void testExplicitFalseKeepsControllerAbsent() {
        assertControllerAbsent(Map.of(ENABLED, "false"));
    }

    @Test
    public void testUnexpectedValueKeepsControllerAbsent() {
        assertControllerAbsent(Map.of(ENABLED, "yes"));
    }

    @Test
    public void testOptInRegistersDevelopmentController() {
        try (var context = startWebContext(Map.of(ENABLED, "true"))) {
            var mapping = context.getBean(RequestMappingHandlerMapping.class);
            assertTrue(mapping.getHandlerMethods().values().stream()
                              .anyMatch(handler ->
                                  handler.getBeanType() == HgTestController.class));
        }
    }

    private static void assertControllerAbsent(Map<String, Object> settings) {
        try (var context = startWebContext(settings)) {
            assertFalse(context.containsBean("hgTestController"));
            var mapping = context.getBean(RequestMappingHandlerMapping.class);
            assertEquals(Map.of(), mapping.getHandlerMethods());
        }
    }

    private static AnnotationConfigWebApplicationContext startWebContext(
            Map<String, Object> settings) {
        var context = new AnnotationConfigWebApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(
                new MapPropertySource("testSettings", settings));
        context.addBeanFactoryPostProcessor(factory ->
                factory.registerSingleton("nodeService", mock(HgStoreNodeService.class)));
        context.register(WebConfig.class);
        context.refresh();
        return context;
    }

    @Configuration
    @ComponentScan(basePackageClasses = HgTestController.class, useDefaultFilters = false,
                   includeFilters = @ComponentScan.Filter(type = FilterType.ASSIGNABLE_TYPE,
                                                          classes = HgTestController.class))
    static class WebConfig {

        @Bean
        RequestMappingHandlerMapping requestMappingHandlerMapping() {
            return new RequestMappingHandlerMapping();
        }
    }
}
