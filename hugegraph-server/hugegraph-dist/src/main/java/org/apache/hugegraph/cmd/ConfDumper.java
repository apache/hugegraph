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

package org.apache.hugegraph.cmd;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.apache.commons.configuration2.io.FileHandler;
import org.apache.hugegraph.config.ConfigOption;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.config.OptionSpace;
import org.apache.hugegraph.config.TypedOption;
import org.apache.hugegraph.dist.RegisterUtil;
import org.apache.hugegraph.util.ConfigUtil;

public class ConfDumper {

    public static final String EOL = System.lineSeparator();

    private static final String REDACTED = "<redacted>";
    private static final Pattern URL_WITH_PROTECTED_PART =
            Pattern.compile("://(?:[^\\s/?#]*@|[^\\s]*[?;#])|" +
                            "(?:^|,)\\s*[^\\s:/@,]+:[^\\s/@,]+@[^\\s/,]+");
    private static final Pattern PROTECTED_ENDPOINT_DELIMITER = Pattern.compile("[@?;#]");
    private static final Pattern ENDPOINT_OPTION = Pattern.compile("[._](?:urls?|endpoints?)(?:_|$)");

    public static void main(String[] args) {
        if (args.length != 1) {
            System.err.println("ConfDumper requires one config file.");
            System.exit(2);
        }

        try {
            Path output = dump(Path.of(args[0]));
            System.out.println("Wrote configuration snapshot to " + output);
        } catch (IOException | ConfigurationException | RuntimeException e) {
            // A parser error can reference the unfiltered source.
            System.err.println("Unable to export the configuration. Check the input and output paths "
                               + "and the syntax of the configured options.");
            System.exit(1);
        }
    }

    static Path dump(Path input) throws IOException, ConfigurationException {
        RegisterUtil.registerBackends();
        RegisterUtil.registerServer();

        var source = HugeConfig.loadConfigFile(input.toString());
        var names = new TreeSet<>(OptionSpace.keys());
        var filtered = new PropertiesConfiguration();
        Set<String> redacted = new HashSet<>();
        for (String name : names) {
            TypedOption<?, ?> option = OptionSpace.get(name);
            Class<?> type = option.dataType();
            boolean containsText = type == String.class || type == String[].class ||
                                   type == List.class;
            if (containsText && ConfigUtil.isSensitiveKey(name)) {
                redacted.add(name);
                continue;
            }
            Object value = source.getProperty(name);
            if (hasProtectedUrl(option, value)) {
                redacted.add(name);
            } else if (value != null) {
                // YAML scalar numbers may use a narrower Java type than the option.
                if (value instanceof Number || value instanceof Boolean) {
                    value = value.toString();
                }
                filtered.setProperty(name, value);
            }
        }

        var effective = new HugeConfig(filtered);
        var snapshot = new PropertiesConfiguration();
        snapshot.getLayout().setLineSeparator(EOL);
        for (String name : names) {
            var option = OptionSpace.get(name);
            Object value = redacted.contains(name) ? REDACTED : effective.get(option);
            snapshot.setProperty(name, hasProtectedUrl(option, value) ? REDACTED :
                                 displayValue(value));
            snapshot.getLayout().setComment(name, option.desc());
        }

        Path output = Path.of(input + ".default").toAbsolutePath();
        if (Files.isSymbolicLink(input) && Files.exists(output) && Files.isSameFile(input, output)) {
            throw new IOException("The input configuration points to the report path");
        }
        Path temp = Files.createTempFile(output.getParent(), ".hugegraph-config-", ".tmp");
        try {
            var handler = new FileHandler(snapshot);
            handler.setEncoding("UTF-8");
            handler.save(temp.toFile());
            Files.move(temp, output, StandardCopyOption.ATOMIC_MOVE,
                       StandardCopyOption.REPLACE_EXISTING);
            return output;
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    private static String displayValue(Object value) {
        return value instanceof Object[] values ? Arrays.toString(values) : String.valueOf(value);
    }

    private static boolean hasProtectedUrl(TypedOption<?, ?> option, Object value) {
        if (value instanceof List<?> values) {
            return values.stream().anyMatch(item -> hasProtectedUrl(option, item));
        }
        if (value instanceof Object[] values) {
            return Arrays.stream(values).anyMatch(item -> hasProtectedUrl(option, item));
        }
        if (!(value instanceof CharSequence text)) {
            return false;
        }
        if (ENDPOINT_OPTION.matcher(option.name()).find() ||
            (option instanceof ConfigOption<?> configOption && configOption.needsUrlNormalization())) {
            // Check addresses even without a scheme, before HugeConfig can log them.
            return PROTECTED_ENDPOINT_DELIMITER.matcher(text).find();
        }
        return URL_WITH_PROTECTED_PART.matcher(text).find();
    }
}
