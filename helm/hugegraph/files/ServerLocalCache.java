// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.configuration2.builder.FileBasedConfigurationBuilder;
import org.apache.commons.configuration2.builder.fluent.Parameters;

/**
 * Sets the vertex and edge cache capacities a Server configuration file does
 * not define yet, and changes nothing else about the file.
 *
 * The Server reads these files with Commons Configuration, so that parser
 * decides which keys are missing. Only the missing lines are written, in
 * front of the existing bytes, so comments, non-ASCII values and the file's
 * owner, mode and links survive. The image rewrites several keys afterwards,
 * so a file whose physical shape those edits could reshape, a repeated key,
 * an escaped image or capacity key or an include is refused.
 */
public final class ServerLocalCache {

    private static final String VERTEX_CAPACITY = "vertex.cache_capacity";
    private static final String EDGE_CAPACITY = "edge.cache_capacity";
    private static final String GREMLIN_GRAPH = "gremlin.graph";
    private static final String PLAIN_GRAPH = "org.apache.hugegraph.HugeFactory";
    private static final String AUTH_GRAPH =
            "org.apache.hugegraph.auth.HugeFactoryAuthProxy";
    private static final String AUTH_GRAPH_LINE = GREMLIN_GRAPH + "=" + AUTH_GRAPH;
    private static final String PLAIN_GRAPH_LINE = GREMLIN_GRAPH + "=" + PLAIN_GRAPH;
    private static final Pattern AUTH_GRAPH_PATTERN =
            Pattern.compile(PLAIN_GRAPH_LINE, Pattern.UNIX_LINES);
    private static final String AUTH_AUTHENTICATOR = "auth.authenticator";
    private static final String AUTH_GRAPH_STORE = "auth.graph_store";
    private static final String AUTH_TOKEN_SECRET = "auth.token_secret";
    private static final String AUTH_BACKUP = "conf-bak";
    private static final String AUTH_GRAPH_FILE = "conf/graphs/hugegraph.properties";
    private static final String GRAPHS = "graphs";
    private static final String DEFAULT_GRAPHS = "./conf/graphs";
    private static final String REST = "conf/rest-server.properties";
    private static final String SUFFIX = ".properties";
    private static final List<String> KEYS = List.of(VERTEX_CAPACITY, EDGE_CAPACITY);
    // Keys the image entrypoint or enable-auth.sh writes or rewrites. An
    // escaped spelling is read by Commons as the same key but not matched by
    // the image's literal grep/sed, so the image would append a second
    // definition.
    private static final List<String> IMAGE_KEYS = List.of(
            "backend", "pd.peers", "usePD", "task.gremlin_timeout", "cluster",
            "server.service_id", "server.graphspace", "restserver.url",
            "server.urls_to_pd", "server.deploy_in_k8s",
            "restserver.min_free_memory", "init_store.enabled",
            "auth.token_secret", "auth.admin_pa", "gremlin.graph",
            "auth.authenticator", "auth.graph_store");
    // The image defaults of CoreOptions.VERTEX_CACHE_CAPACITY and
    // EDGE_CACHE_CAPACITY, pinned so that server.localCache=enabled keeps its
    // meaning when a later Server defaults shared-storage caches to zero.
    private static final String VERTEX_DEFAULT = "10000000";
    private static final String EDGE_DEFAULT = "1000000";
    private static final String MARKER = "server.localCache: applied";
    // Setting the capacities explicitly avoids only the write-time refusals
    // for a file this process cannot update; shape, include, readability and
    // non-regular-file refusals still stop the Pod.
    private static final String ADVICE =
            "; set " + VERTEX_CAPACITY + " and " + EDGE_CAPACITY + " in it explicitly";
    private static final String PLAIN_LINES =
            "; give every property its own line ending in a newline, with no" +
            " carriage return and no line ending in a backslash";
    private static final String NO_INCLUDE =
            "; inline the included file and remove the directive";
    private static final String INCLUDE = "include";
    private static final String INCLUDE_OPTIONAL = "includeoptional";
    // PropertiesReader trims every character up to this one from the end of a
    // line before it decides whether the line continues.
    private static final char TRIMMED = '\u0020';

    static {
        // Name the directives nothing, so the parser recognizes none of them
        // and leaves every one an ordinary key to look for. Asking the parser
        // rather than reading the bytes is what makes an escaped, continued or
        // separated spelling impossible to hide.
        PropertiesConfiguration.setInclude("");
        PropertiesConfiguration.setIncludeOptional("");
    }

    private ServerLocalCache() {
    }

    /** The file as the Server reads it, except that no include is followed. */
    private static PropertiesConfiguration read(Path path) {
        try {
            return new FileBasedConfigurationBuilder<>(PropertiesConfiguration.class)
                    .configure(new Parameters().properties().setFile(path.toFile()))
                    .getConfiguration();
        } catch (Exception failure) {
            throw new IllegalStateException("cannot read " + path +
                                            "; fix its syntax or make it readable");
        }
    }

    private static byte[] readBytes(Path path) {
        try {
            return Files.readAllBytes(path);
        } catch (IOException failure) {
            throw new IllegalStateException("cannot read " + path +
                                            "; make it readable", failure);
        }
    }

    /** Refuses a file the image's line edits or Commons continuations could reshape. */
    private static void requirePlainLines(Path view, byte[] content) {
        if (content.length > 0 && content[content.length - 1] != '\n') {
            throw new IllegalStateException(
                    view + " does not end with a newline, so a line wait-storage.sh" +
                    " appends would join the last property; the records cannot be" +
                    " told apart here" + PLAIN_LINES);
        }
        for (byte value : content) {
            if (value == 0) {
                throw new IllegalStateException(
                        view + " contains a NUL byte, so the lines the Server image" +
                        " rewrites cannot be told apart here" + PLAIN_LINES);
            }
            if (value == '\r') {
                throw new IllegalStateException(
                        view + " has a carriage return, so the lines the Server image" +
                        " rewrites cannot be told apart here" + PLAIN_LINES);
            }
        }
        String text = new String(content, StandardCharsets.ISO_8859_1);
        int start = 0;
        for (int index = 0; index <= text.length(); index++) {
            if (index != text.length() && text.charAt(index) != '\n') {
                continue;
            }
            String line = text.substring(start, index);
            start = index + 1;
            // PropertiesReader.readProperty skips a comment or blank line
            // outright, so such a line never continues into the next one.
            if (isCommentLine(line)) {
                continue;
            }
            // It then trims the line before it counts the trailing
            // backslashes, so the trimmed characters must not hide a
            // continuation: the end of the trimmed line is what it sees.
            int end = line.length();
            while (end > 0 && line.charAt(end - 1) <= TRIMMED) {
                end--;
            }
            int backslashes = 0;
            for (int at = end - 1; at >= 0 && line.charAt(at) == '\\'; at--) {
                backslashes++;
            }
            if (backslashes % 2 != 0) {
                throw new IllegalStateException(
                        view + " continues a line into the next one, so the lines the" +
                        " Server image rewrites cannot be told apart here" + PLAIN_LINES);
            }
        }
    }

    /** What PropertiesReader.isCommentLine skips: a blank or commented line. */
    private static boolean isCommentLine(String line) {
        String trimmed = line.trim();
        return trimmed.isEmpty() || trimmed.charAt(0) == '#' || trimmed.charAt(0) == '!';
    }

    private static void requireNoInclude(Path view, PropertiesConfiguration properties) {
        Iterator<String> keys = properties.getKeys();
        while (keys.hasNext()) {
            String key = keys.next();
            if (INCLUDE.equalsIgnoreCase(key) || INCLUDE_OPTIONAL.equalsIgnoreCase(key)) {
                throw new IllegalStateException(
                        view + " includes another file, so what the Server reads" +
                        " cannot be decided here" + NO_INCLUDE);
            }
        }
    }

    private static void requireUniqueKeys(Path view, PropertiesConfiguration properties) {
        Iterator<String> keys = properties.getKeys();
        while (keys.hasNext()) {
            String key = keys.next();
            if (properties.getProperty(key) instanceof List) {
                throw new IllegalStateException(
                        view + " defines " + key + " more than once; keep one" +
                        " definition per property");
            }
        }
    }

    private static void requireLiteralKeys(Path view, String text,
                                           PropertiesConfiguration properties) {
        for (String key : IMAGE_KEYS) {
            if (properties.getProperty(key) == null || hasLiteralKey(text, key)) {
                continue;
            }
            throw new IllegalStateException(
                    view + " spells " + key + " with escapes, so the Server image" +
                    " would not match its existing line; spell the key literally");
        }
        for (String key : KEYS) {
            if (properties.getProperty(key) == null) {
                continue;
            }
            if (!hasLiteralKey(text, key)) {
                throw new IllegalStateException(
                        view + " spells " + key + " with escapes; wait-storage.sh" +
                        " matches raw lines, so spell the key literally");
            }
            if (!hasLiteralAssignment(text, key)) {
                throw new IllegalStateException(
                        view + " must write " + key + " as " + key + "=value;" +
                        " wait-storage.sh matches the key only before =");
            }
        }
    }

    /**
     * Refuses a rest file enable-auth.sh would give a second definition or
     * whose token secret it would rewrite in the graph file, and a graph file
     * that would load without the auth proxy.
     */
    private static void requireAuthWriters(Path view, String text,
                                           PropertiesConfiguration properties,
                                           boolean rest, boolean rewritten) {
        if (rest) {
            for (String key : List.of(AUTH_AUTHENTICATOR, AUTH_GRAPH_STORE)) {
                if (properties.getProperty(key) != null) {
                    throw new IllegalStateException(
                            view + " defines " + key + ", which enable-auth.sh" +
                            " appends again when authentication is enabled; remove it");
                }
            }
            if (properties.getProperty(AUTH_TOKEN_SECRET) != null &&
                tokenSecretMatches(text)) {
                throw new IllegalStateException(
                        view + " defines " + AUTH_TOKEN_SECRET + " with text that" +
                        " enable-auth.sh would rewrite in " + AUTH_GRAPH_FILE +
                        "; choose a value that does not match " + PLAIN_GRAPH_LINE);
            }
            return;
        }
        if (!rewritten) {
            if (!AUTH_GRAPH.equals(properties.getProperty(GREMLIN_GRAPH))) {
                throw new IllegalStateException(
                        view + " must name " + AUTH_GRAPH + " in " + GREMLIN_GRAPH +
                        " while authentication is enabled, because enable-auth.sh" +
                        " rewrites only " + AUTH_GRAPH_FILE + "; write " +
                        GREMLIN_GRAPH + "=" + AUTH_GRAPH);
            }
            return;
        }
        if (localeDependentMatch(text)) {
            throw new IllegalStateException(
                    view + " has a non-ASCII line that matches the " + GREMLIN_GRAPH +
                    " line enable-auth.sh rewrites; keep that line ASCII, because" +
                    " the script's sed matches it differently in a UTF-8 locale" +
                    " and in the C locale");
        }
        Map<String, Object> before = resolved(properties);
        Map<String, Object> after = resolved(readString(rewriteAuthGraph(text)));
        Map<String, Object> beforeOthers = new LinkedHashMap<>(before);
        Map<String, Object> afterOthers = new LinkedHashMap<>(after);
        beforeOthers.remove(GREMLIN_GRAPH);
        afterOthers.remove(GREMLIN_GRAPH);
        if (!beforeOthers.equals(afterOthers) ||
            !AUTH_GRAPH.equals(after.get(GREMLIN_GRAPH))) {
            throw new IllegalStateException(
                    view + " does not resolve " + GREMLIN_GRAPH + " to " + AUTH_GRAPH +
                    " after enable-auth.sh runs; write " + GREMLIN_GRAPH + "=" +
                    PLAIN_GRAPH + " or " + AUTH_GRAPH_LINE);
        }
    }

    private static boolean tokenSecretMatches(String text) {
        return tokenSecretMatchesIn(text) ||
               tokenSecretMatchesIn(new String(
                       text.getBytes(StandardCharsets.ISO_8859_1),
                       StandardCharsets.UTF_8));
    }

    private static boolean tokenSecretMatchesIn(String text) {
        Pattern key = Pattern.compile("^\\s*" + Pattern.quote(AUTH_TOKEN_SECRET) +
                                      "(?:\\s*[:=]|\\s+|\\s*$)");
        for (String line : text.split("\n", -1)) {
            if (key.matcher(line).find() && AUTH_GRAPH_PATTERN.matcher(line).find()) {
                return true;
            }
        }
        return false;
    }

    private static boolean localeDependentMatch(String text) {
        String utf8 = new String(text.getBytes(StandardCharsets.ISO_8859_1),
                                 StandardCharsets.UTF_8);
        if (utf8.equals(text)) {
            return false;
        }
        String[] bytes = text.split("\n", -1);
        String[] chars = utf8.split("\n", -1);
        for (int index = 0; index < bytes.length && index < chars.length; index++) {
            boolean byteMatch = AUTH_GRAPH_PATTERN.matcher(bytes[index]).find();
            boolean charMatch = AUTH_GRAPH_PATTERN.matcher(chars[index]).find();
            if (byteMatch != charMatch ||
                ((byteMatch || charMatch) && !isAscii(bytes[index]))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isAscii(String line) {
        for (int index = 0; index < line.length(); index++) {
            if (line.charAt(index) > 0x7F) {
                return false;
            }
        }
        return true;
    }

    private static boolean isBlank(String value) {
        for (int index = 0; index < value.length(); index++) {
            char character = value.charAt(index);
            if (!Character.isWhitespace(character) &&
                !Character.isSpaceChar(character)) {
                return false;
            }
        }
        return true;
    }

    private static String rewriteAuthGraph(String text) {
        StringBuilder rewritten = new StringBuilder(text.length());
        for (String line : text.split("\n", -1)) {
            Matcher matcher = AUTH_GRAPH_PATTERN.matcher(line);
            int start = 0;
            while (matcher.find()) {
                rewritten.append(line, start, matcher.start()).append(AUTH_GRAPH_LINE);
                start = matcher.end();
            }
            rewritten.append(line, start, line.length()).append('\n');
        }
        return rewritten.toString();
    }

    private static PropertiesConfiguration readString(String text) {
        try {
            PropertiesConfiguration properties = new PropertiesConfiguration();
            properties.read(new StringReader(text));
            return properties;
        } catch (Exception failure) {
            throw new IllegalStateException("cannot parse the rewritten configuration");
        }
    }

    private static boolean hasLiteralKey(String text, String key) {
        Pattern pattern = Pattern.compile("^\\s*" + Pattern.quote(key) +
                                          "(?:\\s*[:=]|\\s+|\\s*$)");
        for (String line : text.split("\n", -1)) {
            if (pattern.matcher(line).find()) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasLiteralAssignment(String text, String key) {
        Pattern pattern = Pattern.compile("^\\s*" + Pattern.quote(key) + "\\s*=");
        for (String line : text.split("\n", -1)) {
            if (pattern.matcher(line).find()) {
                return true;
            }
        }
        return false;
    }

    private static String capacity(String key, boolean disabled) {
        if (disabled) {
            return "0";
        }
        return VERTEX_CAPACITY.equals(key) ? VERTEX_DEFAULT : EDGE_DEFAULT;
    }

    private static Path graphDirectory(Path root, PropertiesConfiguration rest)
            throws IOException {
        // HugeConfig.get reads the raw property, so a value that interpolates
        // another key is used literally by the Server and must be here too.
        Object raw = rest.getProperty(GRAPHS);
        String directory;
        if (raw == null) {
            directory = DEFAULT_GRAPHS;
        } else if (raw instanceof String) {
            directory = (String) raw;
        } else {
            throw new IllegalStateException("option '" + GRAPHS +
                                            "' must have one value in " + REST);
        }
        if (directory.isBlank()) {
            throw new IllegalStateException("option '" + GRAPHS + "' must not be empty");
        }
        // ConfigUtil.scanGraphsDir resolves a relative path against
        // Paths.get(...).toAbsolutePath(), which the JVM bases on user.dir
        // rather than on the process working directory. A Server started with
        // another user.dir scans another directory, so this process refuses
        // to guess which one it is.
        Path scanned = root.resolve(directory).normalize();
        if (!Files.isDirectory(scanned)) {
            throw new IllegalStateException(
                    "missing graph directory " + scanned +
                    "; restore it or point 'graphs' at an existing directory");
        }
        Path real = scanned.toRealPath();
        if (!real.startsWith(root)) {
            throw new IllegalStateException("graph directory " + real +
                                            " must stay inside the working directory " + root +
                                            "; point 'graphs' at a directory inside it");
        }
        return scanned;
    }

    private static Object identity(Path path) throws IOException {
        // Links and hard links name one file, which must be written once.
        Object key = Files.readAttributes(path, BasicFileAttributes.class).fileKey();
        return key != null ? key : path.toRealPath();
    }

    private static boolean sameDirectoryEntry(Path first, Path second) throws IOException {
        Path left = first.toAbsolutePath().normalize();
        Path right = second.toAbsolutePath().normalize();
        return left.getFileName().equals(right.getFileName()) &&
               left.getParent().toRealPath().equals(right.getParent().toRealPath());
    }

    private static byte[] prepended(byte[] original, List<String> keys, boolean disabled) {
        StringBuilder lines = new StringBuilder();
        for (String key : keys) {
            lines.append(key).append('=').append(capacity(key, disabled)).append('\n');
        }
        // The block ends in a line terminator, so the file's own first line
        // starts where it did and nothing in front can continue into it.
        byte[] head = lines.toString().getBytes(StandardCharsets.ISO_8859_1);
        byte[] merged = new byte[head.length + original.length];
        System.arraycopy(head, 0, merged, 0, head.length);
        System.arraycopy(original, 0, merged, head.length, original.length);
        return merged;
    }

    private static Map<String, Object> resolved(PropertiesConfiguration properties) {
        Map<String, Object> values = new LinkedHashMap<>();
        properties.getKeys().forEachRemaining(key -> values.put(key, properties.getProperty(key)));
        return values;
    }

    private static void verify(Path view, Map<String, Object> before,
                               List<String> added, boolean disabled) throws Exception {
        Map<String, Object> now = resolved(read(view));
        Set<String> expected = new LinkedHashSet<>(before.keySet());
        expected.addAll(added);
        // The messages name keys only: a property value can be a credential,
        // and a rejected configuration is printed to the Pod log.
        if (!expected.equals(now.keySet())) {
            throw new IllegalStateException(
                    "writing " + view + " would change the keys it defines" + ADVICE);
        }
        for (Map.Entry<String, Object> entry : before.entrySet()) {
            if (!Objects.equals(entry.getValue(), now.get(entry.getKey()))) {
                throw new IllegalStateException(
                        "writing " + view + " would change " + entry.getKey() + ADVICE);
            }
        }
        for (String key : added) {
            if (!capacity(key, disabled).equals(now.get(key))) {
                throw new IllegalStateException(
                        "writing " + view + " would not define " + key + ADVICE);
            }
        }
    }

    private static void rollback(Map<Path, byte[]> originals, Throwable failure) {
        List<Path> unrestored = new ArrayList<>();
        for (Map.Entry<Path, byte[]> original : originals.entrySet()) {
            try {
                Files.write(original.getKey(), original.getValue(),
                            StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
            } catch (IOException e) {
                unrestored.add(original.getKey());
                failure.addSuppressed(e);
            }
        }
        if (!unrestored.isEmpty()) {
            // A half-applied set is worse than no change at all, so say which
            // files still hold the new lines instead of starting on them.
            throw new IllegalStateException(
                    "could not roll back " + unrestored +
                    "; restore them before starting the Server", failure);
        }
    }

    /**
     * Refuses a Server that would resolve a relative graph path elsewhere:
     * an option can move user.dir or name an argument file that does.
     */
    private static void requireSameBaseDirectory(Path workingDirectory) throws IOException {
        // The wrapper passes these under names the JVM ignores so no agent
        // runs before main; scanning first reports the option, not a path error.
        for (String variable : List.of("LOCAL_CACHE_JAVA_OPTS",
                                       "LOCAL_CACHE_JAVA_OPTIONS",
                                       "LOCAL_CACHE_JDK_JAVA_OPTIONS",
                                       "LOCAL_CACHE_JAVA_TOOL_OPTIONS",
                                       "LOCAL_CACHE_UNDERSCORE_JAVA_OPTIONS",
                                       "LOCAL_CACHE_IBM_JAVA_OPTIONS",
                                       "LOCAL_CACHE_OPENJ9_JAVA_OPTIONS")) {
            String options = System.getenv(variable);
            if (options != null && !options.isEmpty() && movesBaseDirectory(options)) {
                String source = variable.equals("LOCAL_CACHE_UNDERSCORE_JAVA_OPTIONS")
                                ? "_JAVA_OPTIONS"
                                : variable.substring("LOCAL_CACHE_".length());
                throw new IllegalStateException(
                        source + " can move user.dir, so the directory the Server" +
                        " resolves a relative graph path against cannot be decided here;" +
                        " do not set user.dir or name an argument file in it");
            }
        }
        // Compared as the directories they name, so a link in one of the two
        // paths does not read as a different working directory.
        Path root = workingDirectory.toRealPath();
        Path base = Paths.get("").toAbsolutePath().normalize().toRealPath();
        if (!base.equals(root)) {
            throw new IllegalStateException(
                    "user.dir " + base + " is not the working directory " + root +
                    " the Server will start in, so the graph directory the Server" +
                    " scans cannot be decided here; start the Server in the directory" +
                    " it resolves a relative graphs path against");
        }
    }

    /**
     * Whether a JVM option string can set user.dir or name a file that does.
     * It splits on whitespace and strips quotes, as the JVM does for its own
     * option variables, and refuses the file forms whose content cannot be
     * read here.
     */
    private static boolean movesBaseDirectory(String options) {
        for (String token : options.split("\\s+")) {
            String option = token.replace("\"", "").replace("'", "");
            if (option.isEmpty()) {
                continue;
            }
            // A -D option takes its value after the first '=', and without one
            // the JVM sets user.dir to the empty string, which is a different
            // base as well. A colon is not a separator here, so a token that
            // only looks like an option is left alone.
            if (option.equals("-Duser.dir") || option.startsWith("-Duser.dir=")) {
                return true;
            }
            if (option.startsWith("@") || option.startsWith("-XX:VMOptionsFile=") ||
                option.startsWith("-Xoptionsfile=")) {
                return true;
            }
        }
        return false;
    }

    private static void apply(Path workingDirectory, boolean disabled, boolean auth)
            throws Exception {
        requireSameBaseDirectory(workingDirectory);
        Path root = workingDirectory.toRealPath();
        Path rest = root.resolve(REST);
        Path backup = root.resolve(AUTH_BACKUP);
        if (auth && Files.exists(backup, LinkOption.NOFOLLOW_LINKS) &&
            !Files.isDirectory(backup)) {
            throw new IllegalStateException(
                    backup + " is not a directory, so enable-auth.sh cannot back up" +
                    " the configuration before it edits it; remove it or make it a" +
                    " directory");
        }
        if (auth && !Files.exists(backup, LinkOption.NOFOLLOW_LINKS) &&
            !Files.isWritable(root)) {
            throw new IllegalStateException(
                    root + " is not writable, so enable-auth.sh cannot create " +
                    AUTH_BACKUP + "; make it writable");
        }
        boolean authWriters = auth && !Files.isDirectory(backup);
        // A configuration this process cannot read is one the Server may still
        // load, and a graph whose capacities stay unset keeps its caches on.
        byte[] restContent = readBytes(rest);
        String restText = new String(restContent, StandardCharsets.ISO_8859_1);
        PropertiesConfiguration restProperties = read(rest);
        requirePlainLines(rest, restContent);
        requireNoInclude(rest, restProperties);
        requireUniqueKeys(rest, restProperties);
        requireLiteralKeys(rest, restText, restProperties);

        Path graphs = graphDirectory(root, restProperties);
        Path authGraph = graphs.resolve("hugegraph.properties");
        Path authGraphReal = Files.exists(authGraph) ? authGraph.toRealPath() : null;
        if (authWriters && authGraphReal == null) {
            throw new IllegalStateException(
                    authGraph + " is missing, so StandardAuthenticator cannot open" +
                    " the auth graph; restore it");
        }
        Path rewritten = root.resolve(AUTH_GRAPH_FILE);
        boolean rewrittenLink = Files.isSymbolicLink(rewritten);
        Path rewrittenReal = Files.exists(rewritten) ? rewritten.toRealPath() : null;

        List<Path> views = new ArrayList<>();
        views.add(rest);
        try (Stream<Path> paths = Files.list(graphs)) {
            for (Path entry : paths.filter(path -> path.getFileName().toString()
                                                     .endsWith(SUFFIX))
                                   .sorted().toList()) {
                if (!Files.isRegularFile(entry)) {
                    throw new IllegalStateException(
                            "cannot read graph configuration " + entry +
                            ": it is not a regular file; remove it or replace it" +
                            " with a regular file");
                }
                views.add(entry);
            }
        }

        Map<Path, Map<String, Object>> before = new LinkedHashMap<>();
        Map<Path, List<String>> missing = new LinkedHashMap<>();
        Map<Path, String> texts = new LinkedHashMap<>();
        Map<Path, PropertiesConfiguration> configurations = new LinkedHashMap<>();
        for (Path view : views) {
            byte[] content = readBytes(view);
            String text = new String(content, StandardCharsets.ISO_8859_1);
            requirePlainLines(view, content);
            PropertiesConfiguration properties = read(view);
            requireNoInclude(view, properties);
            requireUniqueKeys(view, properties);
            requireLiteralKeys(view, text, properties);
            texts.put(view, text);
            configurations.put(view, properties);
            List<String> absent = new ArrayList<>();
            for (String key : KEYS) {
                Object value = properties.getProperty(key);
                if (value == null) {
                    absent.add(key);
                } else if (value instanceof String && isBlank((String) value)) {
                    throw new IllegalStateException(
                            "option '" + key + "' in " + view + " is empty" +
                            "; set a number (0 disables the cache) or remove it");
                }
            }
            // Every resolved value, not only the capacities: a write that
            // changes an unrelated property must be detected and undone.
            before.put(view, resolved(properties));
            missing.put(view, absent);
        }

        Map<Object, Path> physical = new LinkedHashMap<>();
        Map<Object, List<String>> additions = new LinkedHashMap<>();
        for (Map.Entry<Path, List<String>> entry : missing.entrySet()) {
            if (entry.getValue().isEmpty()) {
                continue;
            }
            Object id = identity(entry.getKey());
            physical.putIfAbsent(id, entry.getKey());
            List<String> keys = additions.computeIfAbsent(id, key -> new ArrayList<>());
            for (String key : entry.getValue()) {
                if (!keys.contains(key)) {
                    keys.add(key);
                }
            }
        }

        // Rejections that need no write are settled before the first one.
        for (Object id : additions.keySet()) {
            Path path = physical.get(id);
            Path real = path.toRealPath();
            if (!real.startsWith(root)) {
                throw new IllegalStateException("cannot update " + path + ": it resolves to " +
                                                real + ", outside the working directory " +
                                                root + ADVICE);
            }
            if (!Files.isWritable(path)) {
                throw new IllegalStateException("cannot update " + path +
                                                ": it is not writable" + ADVICE);
            }
        }
        if (authWriters) {
            for (Path view : views) {
                boolean simulated;
                if (rewrittenLink) {
                    simulated = sameDirectoryEntry(view, rewritten);
                } else {
                    simulated = rewrittenReal != null &&
                                view.toRealPath().equals(rewrittenReal);
                }
                requireAuthWriters(view, texts.get(view), configurations.get(view),
                                   view.equals(rest), simulated);
            }
        }

        Map<Path, byte[]> originals = new LinkedHashMap<>();
        try {
            for (Map.Entry<Object, List<String>> entry : additions.entrySet()) {
                Path path = physical.get(entry.getKey());
                byte[] original = readBytes(path);
                originals.put(path, original);
                Files.write(path, prepended(original, entry.getValue(), disabled),
                            StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
            }
            for (Path view : before.keySet()) {
                verify(view, before.get(view),
                       additions.getOrDefault(identity(view), List.of()), disabled);
            }
        } catch (Throwable failure) {
            // A write that changes what a configuration resolves to must not
            // survive, so the Pod stops with the files it started with.
            rollback(originals, failure);
            throw failure;
        }
    }

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 2 || !arguments[0].equals("apply")) {
            throw new IllegalArgumentException(
                    "usage: ServerLocalCache apply working-directory");
        }
        apply(Path.of(arguments[1]),
              Boolean.parseBoolean(System.getenv("LOCAL_CACHE_DISABLED")),
              Boolean.parseBoolean(System.getenv("LOCAL_CACHE_AUTH")));
        // The wrapper relies on this marker rather than on the exit status, so
        // that a runtime which prints and exits before this point cannot let
        // the Pod start with its caches still on. The wrapper keeps the JVM
        // option variables out of this process for the same reason.
        System.out.println(MARKER);
    }
}
