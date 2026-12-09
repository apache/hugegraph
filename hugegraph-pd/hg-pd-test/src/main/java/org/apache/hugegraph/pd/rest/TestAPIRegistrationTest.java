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

package org.apache.hugegraph.pd.rest;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.hugegraph.pd.config.PDConfig;
import org.junit.Test;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;
import org.springframework.core.env.MapPropertySource;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

public class TestAPIRegistrationTest {

    private static final String ENABLED = "pd.debug-rest.enabled";

    @Test
    public void testWebConfigIsExcludedFromComponentScanning() {
        var scanner = new ClassPathScanningCandidateComponentProvider(true);
        var candidates = scanner.findCandidateComponents(WebConfig.class.getPackageName());
        assertFalse(candidates.stream().anyMatch(bean ->
                WebConfig.class.getName().equals(bean.getBeanClassName())));
    }

    @Test
    public void testDebugRoutesAreAbsentByDefault() {
        assertDebugRoutesAbsent(Map.of());
    }

    @Test
    public void testExplicitFalseKeepsDebugRoutesAbsent() {
        assertDebugRoutesAbsent(Map.of(ENABLED, "false"));
    }

    @Test
    public void testUnexpectedValueKeepsDebugRoutesAbsent() {
        assertDebugRoutesAbsent(Map.of(ENABLED, "yes"));
    }

    @Test
    public void testOptInRegistersExistingDebugRoutes() {
        try (var context = startWebContext(Map.of(ENABLED, "true"))) {
            var mappings = context.getBean(RequestMappingHandlerMapping.class);
            Set<String> debugRoutes = mappings.getHandlerMethods().entrySet().stream()
                                              .filter(entry -> entry.getValue().getBeanType() ==
                                                               TestAPI.class)
                                              .flatMap(entry ->
                                                  entry.getKey().getPatternValues().stream())
                                              .collect(Collectors.toSet());

            assertEquals(Set.of("/test/discovery/{appName}", "/test/pulse", "/test/partition",
                                "/test/queue"), debugRoutes);
        }
    }

    private static void assertDebugRoutesAbsent(Map<String, Object> settings) {
        try (var context = startWebContext(settings)) {
            assertFalse(context.containsBean("testAPI"));
            var mappings = context.getBean(RequestMappingHandlerMapping.class);
            assertEquals(Map.of(), mappings.getHandlerMethods());
        }
    }

    private static AnnotationConfigWebApplicationContext startWebContext(
            Map<String, Object> settings) {
        var context = new AnnotationConfigWebApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(
                new MapPropertySource("testSettings", settings));
        // Supply the unused dependency without starting Raft or a backing store.
        context.addBeanFactoryPostProcessor(factory ->
                factory.registerSingleton("pdConfig", new PDConfig()));
        context.register(WebConfig.class);
        context.refresh();
        return context;
    }

    // The isolated context registers this class explicitly.
    @ComponentScan(basePackageClasses = TestAPI.class, useDefaultFilters = false,
                   includeFilters = @ComponentScan.Filter(type = FilterType.ASSIGNABLE_TYPE,
                                                          classes = TestAPI.class))
    static class WebConfig {

        @Bean
        RequestMappingHandlerMapping requestMappingHandlerMapping() {
            return new RequestMappingHandlerMapping();
        }
    }
}
