/*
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

package org.apache.hugegraph.unit.util;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.Comparator;
import java.util.List;

import org.apache.commons.collections.IteratorUtils;
import org.apache.hugegraph.perf.PerfUtil;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.unit.BaseUnitTest;
import org.apache.hugegraph.util.ReflectionUtil;
import org.junit.Test;

import com.google.common.reflect.ClassPath.ClassInfo;

import javassist.NotFoundException;

public class ReflectionUtilTest extends BaseUnitTest {

    @Test
    public void testIsSimpleType() {
        Assert.assertTrue(ReflectionUtil.isSimpleType(byte.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(char.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(short.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(int.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(long.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(float.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(double.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(boolean.class));

        Assert.assertTrue(ReflectionUtil.isSimpleType(Byte.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(Character.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(Short.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(Integer.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(Long.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(Float.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(Double.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(Boolean.class));
        Assert.assertTrue(ReflectionUtil.isSimpleType(String.class));

        Assert.assertFalse(ReflectionUtil.isSimpleType(Object.class));
        Assert.assertFalse(ReflectionUtil.isSimpleType(BaseUnitTest.class));
    }

    @Test
    public void testGetMethodsAnnotatedWith() {
        List<Method> methods;

        methods = ReflectionUtil.getMethodsAnnotatedWith(MethodFixture.Child.class,
                                                         PerfUtil.Watched.class, false);
        methods.sort((m1, m2) -> m1.getName().compareTo(m2.getName()));
        Assert.assertEquals(2, methods.size());
        Assert.assertEquals("func1", methods.get(0).getName());
        Assert.assertEquals("func3", methods.get(1).getName());


        methods = ReflectionUtil.getMethodsAnnotatedWith(MethodFixture.Child.class,
                                                         PerfUtil.Watched.class, true);
        methods.sort((m1, m2) -> m1.getName().compareTo(m2.getName()));
        Assert.assertEquals(3, methods.size());
        Assert.assertEquals("func", methods.get(0).getName());
        Assert.assertEquals("func1", methods.get(1).getName());
        Assert.assertEquals("func3", methods.get(2).getName());
    }

    @Test
    public void testClasses() throws IOException {
        @SuppressWarnings("unchecked")
        List<ClassInfo> classes = IteratorUtils.toList(ReflectionUtil.classes(
                                  "org.apache.hugegraph.util"));
        Assert.assertEquals(20, classes.size());
        classes.sort(Comparator.comparing(ClassInfo::getName));
        Assert.assertEquals("org.apache.hugegraph.util.Bytes",
                            classes.get(0).getName());
        Assert.assertEquals("org.apache.hugegraph.util.CheckSocket",
                            classes.get(1).getName());
        Assert.assertEquals("org.apache.hugegraph.util.CollectionUtil",
                            classes.get(2).getName());
        Assert.assertEquals("org.apache.hugegraph.util.DateUtil",
                            classes.get(3).getName());
    }

    @Test
    public void testSuperClasses() throws NotFoundException {
        List<String> classes = ReflectionUtil.superClasses(MethodFixture.Child.class.getName());
        Assert.assertEquals(2, classes.size());
        classes.sort(String::compareTo);
        Assert.assertEquals(Object.class.getName(), classes.get(0));
        Assert.assertEquals(MethodFixture.Parent.class.getName(), classes.get(1));
    }

    @Test
    public void testNestedClasses() throws NotFoundException {
        List<String> classes = ReflectionUtil.nestedClasses(MethodFixture.class.getName());
        Assert.assertEquals(5, classes.size());
        classes.sort(String::compareTo);
        Assert.assertEquals(MethodFixture.Auxiliary.class.getName(), classes.get(0));
        Assert.assertEquals(MethodFixture.Child.class.getName(), classes.get(1));
        Assert.assertEquals(MethodFixture.Empty.class.getName(), classes.get(2));
        Assert.assertEquals(MethodFixture.Marker.class.getName(), classes.get(3));
        Assert.assertEquals(MethodFixture.Parent.class.getName(), classes.get(4));
    }

    @Test
    public void testPackageName() {
        String clazz = "org.apache.hugegraph.unit.perf.testclass2.Test";
        Assert.assertEquals("org.apache.hugegraph.unit.perf.testclass2",
                            ReflectionUtil.packageName(clazz));

        clazz = "org.apache.hugegraph.unit.perf.testclass2.Test$Bar";
        Assert.assertEquals("org.apache.hugegraph.unit.perf.testclass2",
                            ReflectionUtil.packageName(clazz));

        clazz = "org.apache.hugegraph.unit.perf.testclass.Test$Bar";
        Assert.assertEquals("org.apache.hugegraph.unit.perf.testclass",
                            ReflectionUtil.packageName(clazz));

        clazz = "org.apache.hugegraph.unit.perf.testclass..Test$Bar";
        Assert.assertEquals("org.apache.hugegraph.unit.perf.testclass.",
                            ReflectionUtil.packageName(clazz));

        clazz = "com";
        Assert.assertEquals("", ReflectionUtil.packageName(clazz));

        clazz = "com.";
        Assert.assertEquals("com", ReflectionUtil.packageName(clazz));

        clazz = "Test";
        Assert.assertEquals("", ReflectionUtil.packageName(clazz));

        clazz = ".Test";
        Assert.assertEquals("", ReflectionUtil.packageName(clazz));
    }

    @Test
    public void testGetMethodsAnnotatedWithOnInterface() {
        List<Method> methods = ReflectionUtil.getMethodsAnnotatedWith(
                               AnnotatedInterface.class, Deprecated.class, true);
        Assert.assertEquals(1, methods.size());
        Assert.assertEquals("old", methods.get(0).getName());
    }

    @Test
    public void testGetMethodsAnnotatedWithOnObject() {
        List<Method> withSuper = ReflectionUtil.getMethodsAnnotatedWith(
                                 Object.class, Deprecated.class, true);
        List<Method> withoutSuper = ReflectionUtil.getMethodsAnnotatedWith(
                                    Object.class, Deprecated.class, false);
        Assert.assertEquals(withoutSuper, withSuper);
    }

    private interface AnnotatedInterface {

        @Deprecated
        void old();

        void current();
    }

    // Keep reflective class loading separate from the fixtures used for bytecode instrumentation.
    public static class MethodFixture {

        public static class Auxiliary {
        }

        public static class Child extends Parent {

            @PerfUtil.Watched
            public void func1() {
            }

            public void func2() {
            }

            @PerfUtil.Watched
            public void func3() {
            }
        }

        public static class Empty {
        }

        public interface Marker {
        }

        public static class Parent {

            @PerfUtil.Watched
            public void func() {
            }
        }
    }
}
