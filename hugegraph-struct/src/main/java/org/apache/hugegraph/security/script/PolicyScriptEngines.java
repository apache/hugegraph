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

import java.util.EnumMap;
import java.util.Map;

import javax.script.Compilable;
import javax.script.ScriptException;

public final class PolicyScriptEngines {

    private static final Map<ScriptExecutionProfile, PolicyScriptEngine> ENGINES =
            new EnumMap<>(ScriptExecutionProfile.class);

    private PolicyScriptEngines() {
    }

    public static synchronized PolicyScriptEngine get(ScriptExecutionProfile profile) {
        return ENGINES.computeIfAbsent(profile, PolicyScriptEngine::new);
    }

    /** A failed compilation is only a successful probe if policy rejected the requested method. */
    public static void verifyRejection(Compilable compiler) throws ScriptException {
        try {
            compiler.compile("System.getProperty('java.version')");
        } catch (ScriptException failure) {
            String message = failure.getMessage();
            if (message != null && message.startsWith("SCRIPT_COMPILE_DENIED: ") &&
                (message.contains("SCRIPT_METHOD_DENIED: java.lang.System#getProperty") ||
                 message.contains("SCRIPT_EXPRESSION_DENIED: static receiver java.lang.System"))) {
                return;
            }
            throw failure;
        }
        throw new IllegalStateException("Script policy rejection check failed");
    }

    public static synchronized void initializeServer() {
        if (!ScriptPolicyRuntime.enabled()) {
            return;
        }
        // Load manifests and validation classes before restricted job workers run.
        Map<ScriptExecutionProfile, PolicyScriptEngine> initialized =
                new EnumMap<>(ScriptExecutionProfile.class);
        try {
            for (ScriptExecutionProfile profile : new ScriptExecutionProfile[]{
                    ScriptExecutionProfile.QUERY, ScriptExecutionProfile.SCHEMA}) {
                if (ENGINES.containsKey(profile)) {
                    continue;
                }
                PolicyScriptEngine engine = new PolicyScriptEngine(profile);
                initialized.put(profile, engine);
                engine.warmUp();
            }
            ENGINES.putAll(initialized);
        } catch (ScriptException | RuntimeException | Error failure) {
            initialized.values().forEach(PolicyScriptEngine::close);
            throw new IllegalStateException("Script policy initialization failed", failure);
        }
    }

    /** Apply the same result boundary to a trusted translator's iterator. */
    public static Object prepareResult(Object value, long deadline) {
        return ScriptResults.prepare(value, deadline);
    }

    public static synchronized void close() {
        ENGINES.values().forEach(PolicyScriptEngine::close);
        ENGINES.clear();
    }
}
