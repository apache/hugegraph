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

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.io.Reader;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.configuration2.builder.fluent.Configurations;
import org.apache.commons.configuration2.convert.ListDelimiterHandler;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.apache.commons.configuration2.io.FileHandler;
import org.apache.hugegraph.dist.RegisterUtil;
import org.apache.hugegraph.util.E;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.nodes.MappingNode;
import org.yaml.snakeyaml.nodes.Node;
import org.yaml.snakeyaml.nodes.NodeTuple;
import org.yaml.snakeyaml.nodes.ScalarNode;
import org.yaml.snakeyaml.nodes.Tag;

/**
 * Reads and updates the authentication properties of the shipped server
 * configurations with the same parsers the server itself uses:
 * PropertiesConfiguration for {@code .properties} files and SnakeYAML (through
 * {@link Settings#read(String)}) for {@code gremlin-server.yaml}. The entrypoint
 * and {@code enable-auth.sh} call this instead of maintaining custom AWK
 * grammars that drift from those parsers.
 *
 * <p>Exit codes: {@code 0} on success, {@code 1} on usage errors, {@code 2}
 * when a configuration cannot be read or written (including one that uses
 * {@code include}/{@code includeoptional}), and {@code 3} when {@code ensure}
 * refuses a conflicting duplicate definition.</p>
 */
public class AuthConfigTool {

    private static final int EXIT_UNREADABLE = 2;
    private static final int EXIT_CONFLICT = 3;

    public static void main(String[] args) {
        E.checkArgument(args.length >= 1,
                        "AuthConfigTool need a subcommand: get|set|" +
                        "set-from-env|ensure|yaml-auth");
        try {
            run(args);
        } catch (ConfigurationException e) {
            System.err.println("AuthConfigTool: " + e.getMessage());
            System.exit(EXIT_UNREADABLE);
        }
    }

    private static void run(String[] args) throws ConfigurationException {
        String command = args[0];
        if ("get".equals(command)) {
            checkArgs(args, 3, "get <properties-file> <key>");
            cmdGet(args[1], args[2]);
        } else if ("set".equals(command)) {
            checkArgs(args, 4, "set <properties-file> <key> <value>");
            cmdSet(args[1], args[2], args[3]);
        } else if ("set-from-env".equals(command)) {
            checkArgs(args, 4,
                      "set-from-env <properties-file> <key> <env-var>");
            String value = System.getenv(args[3]);
            E.checkArgument(value != null,
                            "Environment variable %s is not set", args[3]);
            cmdSet(args[1], args[2], value);
        } else if ("ensure".equals(command)) {
            E.checkArgument(args.length == 4 || args.length == 5,
                            "Usage: AuthConfigTool ensure " +
                            "<properties-file> <key> <value> [strict]");
            boolean strict = args.length == 5 && "strict".equals(args[4]);
            E.checkArgument(args.length == 4 || strict,
                            "Usage: AuthConfigTool ensure " +
                            "<properties-file> <key> <value> [strict]");
            cmdEnsure(args[1], args[2], args[3], strict);
        } else if ("yaml-auth".equals(command)) {
            checkArgs(args, 3,
                      "yaml-auth <gremlin-server.yaml> <expected-class>");
            cmdYamlAuth(args[1], args[2]);
        } else {
            E.checkArgument(false, "Unknown subcommand: %s", command);
        }
    }

    private static void checkArgs(String[] args, int expected, String usage) {
        E.checkArgument(args.length == expected,
                        "Usage: AuthConfigTool " + usage);
    }

    private static PropertiesConfiguration load(String file) {
        RegisterUtil.registerServer();
        // Load through a plain PropertiesConfiguration -- the parser
        // HugeConfig wraps -- rather than HugeConfig itself. HugeConfig
        // validates every registered option while loading and rejects a
        // file that defines a string option twice, which is exactly the
        // mounted-config state get/ensure exist to read and repair
        // (first definition wins, duplicates collapse). The server still
        // validates on startup; this tool only reads and rewrites.
        refuseInclude(file);
        try {
            PropertiesConfiguration config =
                    new Configurations().properties(new File(file));
            config.setIOFactory(SAFE_IO);
            return config;
        } catch (ConfigurationException | RuntimeException e) {
            System.err.println("AuthConfigTool: cannot read " + file +
                               ": " + e.getMessage());
            System.exit(EXIT_UNREADABLE);
            throw new AssertionError("unreachable");
        }
    }

    // HugeConfig honors `include`/`includeoptional`; this writer would drop
    // the directive and flatten the included keys into the file, so such a
    // file is refused instead.
    private static void refuseInclude(String file) {
        try (BufferedReader reader = Files.newBufferedReader(
                Paths.get(file), StandardCharsets.ISO_8859_1)) {
            String line;
            int number = 0;
            while ((line = reader.readLine()) != null) {
                number++;
                String stripped = line.stripLeading();
                if (stripped.isEmpty() || stripped.startsWith("#") ||
                    stripped.startsWith("!")) {
                    continue;
                }
                String key = stripped.split("[=:\\s]", 2)[0];
                if ("include".equals(key) || "includeoptional".equals(key)) {
                    System.err.println("AuthConfigTool: " + file + " line " +
                                       number + " uses " + key + ", which " +
                                       "this tool cannot rewrite; edit the " +
                                       "file by hand");
                    System.exit(EXIT_UNREADABLE);
                }
            }
        } catch (IOException e) {
            System.err.println("AuthConfigTool: cannot read " + file + ": " +
                               e.getMessage());
            System.exit(EXIT_UNREADABLE);
        }
    }

    // The default writer joins keys and values with " = " and escapes a
    // supplementary character as a single unicode escape of its code point,
    // which every properties reader turns into two unrelated chars. Writing
    // "=" separated lines and escaping each UTF-16 unit (the shape
    // java.util.Properties reads back exactly) keeps a saved value equal to
    // the value the server held, and keeps keys the entrypoint greps for
    // ("restserver.url=") in the form it expects.
    private static final PropertiesConfiguration.IOFactory SAFE_IO =
            new PropertiesConfiguration.IOFactory() {
                @Override
                public PropertiesConfiguration.PropertiesReader
                        createPropertiesReader(Reader reader) {
                    return new PropertiesConfiguration.PropertiesReader(reader);
                }

                @Override
                public PropertiesConfiguration.PropertiesWriter
                        createPropertiesWriter(Writer writer,
                                               ListDelimiterHandler handler) {
                    return new SafePropertiesWriter(writer, handler);
                }
            };

    private static final class SafePropertiesWriter
            extends PropertiesConfiguration.PropertiesWriter {

        SafePropertiesWriter(Writer writer, ListDelimiterHandler handler) {
            super(writer, handler);
        }

        @Override
        public void writeProperty(String key, Object value, boolean escape)
                throws IOException {
            // A key defined more than once arrives as a List; write every
            // definition back on its own line so the file keeps all of them.
            if (value instanceof List) {
                writeProperty(key, (List<?>) value);
                return;
            }
            // `escape` only asks for the value to be escaped as a single
            // line; the key is always escaped, as the base writer does, so a
            // key holding a space or separator survives a save unchanged.
            writeln(escapeKey(key) + getGlobalSeparator() +
                    escapeValue(String.valueOf(value)));
        }

        private static String escapeValue(String value) {
            StringBuilder escaped = new StringBuilder(value.length() + 8);
            for (int i = 0; i < value.length(); i++) {
                char ch = value.charAt(i);
                switch (ch) {
                    case '\\':
                        escaped.append("\\\\");
                        break;
                    case '\t':
                        escaped.append("\\t");
                        break;
                    case '\n':
                        escaped.append("\\n");
                        break;
                    case '\r':
                        escaped.append("\\r");
                        break;
                    case '\f':
                        escaped.append("\\f");
                        break;
                    case ' ':
                        escaped.append("\\u0020");
                        break;
                    default:
                        if (ch < 0x20 || ch > 0x7e) {
                            escaped.append(String.format("\\u%04x",
                                                         (int) ch));
                        } else {
                            escaped.append(ch);
                        }
                }
            }
            return escaped.toString();
        }
    }

    private static void save(PropertiesConfiguration config, String file)
            throws ConfigurationException {
        // Every save goes out with "=" as the separator, whether the file
        // on disk used " = " or nothing: read_property() in util.sh only
        // matches "key=", and a default-loaded layout would write "key = ".
        config.getLayout().setGlobalSeparator("=");
        FileHandler handler = new FileHandler(config);
        // The file is loaded as ISO-8859-1; saving it in the JVM default
        // (UTF-8) would double the bytes of every non-ASCII comment.
        handler.setEncoding("ISO-8859-1");
        handler.save(new File(file));
    }

    private static List<String> stringValues(Object value) {
        List<String> values = new ArrayList<>();
        if (value == null) {
            return values;
        }
        if (value instanceof List) {
            for (Object item : (List<?>) value) {
                values.add(item == null ? "" : String.valueOf(item));
            }
        } else {
            values.add(String.valueOf(value));
        }
        return values;
    }

    private static void printOut(String value) {
        // stdout is this tool's API (the shell scripts capture it); write
        // through a PrintWriter, as checkstyle bans direct println calls.
        new PrintWriter(System.out, true).println(value);
    }

    private static void cmdGet(String file, String key) {
        PropertiesConfiguration config = load(file);
        List<String> values = stringValues(config.getProperty(key));
        // PropertiesConfiguration returns every definition of a key as a list;
        // the server reads the first one, so answer with that one.
        printOut(values.isEmpty() ? "" : values.get(0));
    }

    private static void cmdSet(String file, String key, String value)
            throws ConfigurationException {
        PropertiesConfiguration config = load(file);
        config.setProperty(key, value);
        save(config, file);
    }

    private static void cmdEnsure(String file, String key, String value,
                                  boolean strict)
            throws ConfigurationException {
        PropertiesConfiguration config = load(file);
        List<String> values = stringValues(config.getProperty(key));
        if (values.isEmpty() || values.get(0).isEmpty()) {
            config.setProperty(key, value);
            save(config, file);
            return;
        }
        if (values.size() > 1) {
            Set<String> distinct = new HashSet<>();
            for (String item : values) {
                if (!item.isEmpty()) {
                    distinct.add(item);
                }
            }
            if (strict && distinct.size() > 1) {
                System.err.println("AuthConfigTool: " + file + " defines " +
                                   key + " more than once with different " +
                                   "values; keep the intended definition " +
                                   "and remove the extras");
                System.exit(EXIT_CONFLICT);
            }
            // Collapse to the first definition: the value the server reads.
            config.setProperty(key, values.get(0));
            save(config, file);
        }
    }

    private static void cmdYamlAuth(String file, String expectedClass) {
        File yaml = new File(file);
        if (!yaml.isFile()) {
            printOut("none");
            return;
        }
        try {
            // Validate with the same reader the server uses; a document it
            // refuses is reported as nameless so callers fail closed.
            Settings.read(file);
        } catch (Exception e) {
            printOut("nameless");
            return;
        }
        printOut(yamlAuthState(yaml, expectedClass));
    }

    private static String yamlAuthState(File yaml, String expectedClass) {
        Node root;
        try (InputStream input = new FileInputStream(yaml)) {
            root = new Yaml().compose(
                    new InputStreamReader(input, StandardCharsets.UTF_8));
        } catch (IOException | RuntimeException e) {
            return "nameless";
        }
        if (!(root instanceof MappingNode)) {
            return "nameless";
        }
        Node authNode = lastValue((MappingNode) root, "authentication");
        if (authNode == null) {
            return "none";
        }
        if (!(authNode instanceof MappingNode)) {
            return "nameless";
        }
        Node authenticator = lastValue((MappingNode) authNode,
                                       "authenticator");
        // `authenticator: null` and `authenticator: ~` parse as scalars whose
        // text is the null spelling; the tag says they name no class, and
        // passing the spelling on as a class is what the server then fails
        // to configure as "null".
        if (!(authenticator instanceof ScalarNode) ||
            Tag.NULL.equals(authenticator.getTag())) {
            return "nameless";
        }
        String className = ((ScalarNode) authenticator).getValue();
        if (className == null || className.isEmpty()) {
            return "nameless";
        }
        return className.equals(expectedClass) ? "matching" : "named";
    }

    private static Node lastValue(MappingNode mapping, String key) {
        Node found = null;
        for (NodeTuple tuple : mapping.getValue()) {
            Node keyNode = tuple.getKeyNode();
            if (keyNode instanceof ScalarNode &&
                key.equals(((ScalarNode) keyNode).getValue())) {
                found = tuple.getValueNode();
            }
        }
        return found;
    }
}
