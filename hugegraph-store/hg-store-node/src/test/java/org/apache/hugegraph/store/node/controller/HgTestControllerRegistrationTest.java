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
import static org.junit.jupiter.api.parallel.Resources.SYSTEM_PROPERTIES;
import static org.mockito.Mockito.mock;

import java.util.Map;

import org.apache.hugegraph.store.node.grpc.HgStoreNodeService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;
import org.springframework.core.env.MapPropertySource;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

@ResourceLock(SYSTEM_PROPERTIES)
public class HgTestControllerRegistrationTest {

    private static final String ENABLED = "app.debug-rest.enabled";

    @Test
    public void testWebConfigIsExcludedFromComponentScanning() {
        var scanner = new ClassPathScanningCandidateComponentProvider(true);
        var candidates = scanner.findCandidateComponents(WebConfig.class.getPackageName());
        assertFalse(candidates.stream().anyMatch(bean ->
                WebConfig.class.getName().equals(bean.getBeanClassName())));
    }

    @Test
    public void testDebugControllerIsAbsentByDefault() {
        assertControllerAbsent(null, Map.of());
    }

    @Test
    public void testPdConfigCannotEnableController() {
        assertControllerAbsent(null, Map.of(ENABLED, "true"));
        assertControllerAbsent("false", Map.of(ENABLED, "true"));
    }

    @Test
    public void testUnexpectedValueKeepsControllerAbsent() {
        assertControllerAbsent("yes", Map.of(ENABLED, "true"));
    }

    @Test
    public void testOptInRegistersDevelopmentController() {
        try (var context = startWebContext("true", Map.of(ENABLED, "false"))) {
            var mapping = context.getBean(RequestMappingHandlerMapping.class);
            assertTrue(mapping.getHandlerMethods().values().stream()
                              .anyMatch(handler ->
                                  handler.getBeanType() == HgTestController.class));
        }
    }

    private static void assertControllerAbsent(String local, Map<String, Object> settings) {
        try (var context = startWebContext(local, settings)) {
            assertFalse(context.containsBean("hgTestController"));
            var mapping = context.getBean(RequestMappingHandlerMapping.class);
            assertEquals(Map.of(), mapping.getHandlerMethods());
        }
    }

    private static AnnotationConfigWebApplicationContext startWebContext(
            String local, Map<String, Object> settings) {
        var context = new AnnotationConfigWebApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(
                new MapPropertySource("pd-config", settings));
        context.addBeanFactoryPostProcessor(factory ->
                factory.registerSingleton("nodeService", mock(HgStoreNodeService.class)));
        context.register(WebConfig.class);
        String previous = System.getProperty(ENABLED);
        try {
            setLocalProperty(local);
            context.refresh();
            return context;
        } finally {
            setLocalProperty(previous);
        }
    }

    private static void setLocalProperty(String value) {
        if (value == null) {
            System.clearProperty(ENABLED);
        } else {
            System.setProperty(ENABLED, value);
        }
    }

    // The isolated context registers this class explicitly.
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
