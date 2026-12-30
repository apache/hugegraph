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

import java.io.File;
import java.io.IOException;
import java.nio.charset.Charset;
import java.security.SecureRandom;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

import org.apache.commons.io.FileUtils;
import org.apache.commons.lang.StringUtils;
import org.apache.hugegraph.pd.client.KvClient;
import org.apache.hugegraph.pd.client.PDConfig;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.kv.ScanPrefixResponse;
import org.apache.hugegraph.pd.grpc.kv.WatchResponse;
import org.springframework.boot.context.event.ApplicationEnvironmentPreparedEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertiesPropertySource;
import org.springframework.core.env.PropertySource;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import com.google.common.base.Charsets;

import io.grpc.StatusRuntimeException;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class PdConfigureListener implements
                                 ApplicationListener<ApplicationEnvironmentPreparedEvent> {

    private static final String CONFIG_PREFIX = "S:";
    private static final String CONFIG_FIX_PREFIX = "S:FS";
    private static final String TIMESTAMP_KEY = "S:Timestamp";
    private static final String PD_CONFIG_FILE_NAME = "application-pd.yml";
    static final String MEMORY_KEY = "rocksdb.total_memory_size";
    // Where an operator sets one Store's RocksDB budget: --rocksdb.total_memory_size, the
    // Docker entrypoint's SPRING_APPLICATION_JSON (HG_STORE_ROCKSDB_TOTAL_MEMORY_SIZE) or
    // -Drocksdb.total_memory_size. Not systemEnvironment: ROCKSDB_TOTAL_MEMORY_SIZE binds to
    // rocksdb's total.memory.size key, so it never sets the budget and must not drop PD's
    private static final String[] MEMORY_OVERRIDE_SOURCES = {"commandLineArgs",
                                                             "spring.application.json",
                                                             "systemProperties"};
    private final String workDir = System.getProperty("user.dir");
    private final String fileSeparator = System.getProperty("file.separator");
    private final String configFilePath =
            workDir + fileSeparator + "conf" + fileSeparator + PD_CONFIG_FILE_NAME;
    private final String restartShellPath = workDir + fileSeparator + "bin" + fileSeparator
                                            + "restart-hugegraph-store.sh";
    private ConfigurableApplicationContext context;
    private File pdConfFile;
    // private String restartPath = workDir + fileSeparator + "lib" + fileSeparator;

    @Override
    public void onApplicationEvent(ApplicationEnvironmentPreparedEvent event) {
        MutablePropertySources sources = event.getEnvironment().getPropertySources();
        String pdAddress = event.getEnvironment().getProperty("pdserver.address");
        pdConfFile = new File(configFilePath);

        KvClient<WatchResponse> client = new KvClient<>(PDConfig.of(pdAddress));
        initializeConfiguration(sources, client);
    }

    private void initializeConfiguration(MutablePropertySources sources,
                                         KvClient<WatchResponse> client) {
        String operation = "read initial configuration from PD";
        try {
            ScanPrefixResponse response = client.scanPrefix(CONFIG_PREFIX);
            String pdConfig = response.getKvsMap().get(CONFIG_FIX_PREFIX);
            if (StringUtils.isEmpty(pdConfig)) {
                operation = "read local configuration";
                if (pdConfFile.exists()) {
                    String config = FileUtils.readFileToString(pdConfFile, Charsets.UTF_8);
                    log.info("Sending local {} to PD with key {}", PD_CONFIG_FILE_NAME, CONFIG_FIX_PREFIX);
                    operation = "publish local configuration to PD";
                    client.put(CONFIG_FIX_PREFIX, config);
                }
            } else if (!updatePdConfig(sources, client, pdConfig)) {
                return;
            }
            operation = "subscribe to PD configuration changes";
            log.info("Listening for Store configuration changes on PD key {}", TIMESTAMP_KEY);
            client.listen(TIMESTAMP_KEY, ignored -> {
                log.info("Received a Store configuration update on PD key {}", TIMESTAMP_KEY);
                String updateOperation = "read updated configuration from PD";
                try {
                    // Prefer the latest configuration so stale properties cannot override the update.
                    ScanPrefixResponse updated = client.scanPrefix(CONFIG_PREFIX);
                    String config = updated.getKvsMap().get(CONFIG_FIX_PREFIX);
                    if (updatePdConfig(sources, client, config)) {
                        updateOperation = "restart after applying PD configuration";
                        restart();
                    }
                } catch (Exception e) {
                    logSyncFailure(updateOperation, e);
                }
            });
        } catch (Exception e) {
            logSyncFailure(operation, e);
        }
    }

    private static void logSyncFailure(String operation, Exception failure) {
        // Keep diagnostics to types and codes so messages and frames cannot expose configuration.
        Throwable cause = failure.getCause();
        String causeType = cause == null ? "none" : cause.getClass().getName();
        String grpcStatus = cause instanceof StatusRuntimeException rpcFailure ?
                            rpcFailure.getStatus().getCode().name() : "none";
        if (failure instanceof PDException) {
            int code = ((PDException) failure).getErrorCode();
            log.error("Failed to {} for Store, errorType={}, pdErrorCode={}, causeType={}, grpcStatus={}",
                      operation, failure.getClass().getSimpleName(), code, causeType, grpcStatus);
        } else {
            log.error("Failed to {} for Store, errorType={}, causeType={}, grpcStatus={}",
                      operation, failure.getClass().getSimpleName(), causeType, grpcStatus);
        }
    }

    private boolean updatePdConfig(MutablePropertySources sources, KvClient<?> client,
                                   String pdConfig) {
        String operation = "parse PD configuration";
        try {
            Properties configs = getYmlConfig(pdConfig);
            operation = "read configuration timestamp from PD";
            String property = client.get(TIMESTAMP_KEY).getValue();
            operation = "parse PD configuration timestamp";
            long pdLastModified = StringUtils.isEmpty(property) ? 0L : Long.parseLong(property);
            operation = "check local configuration timestamp";
            if (!pdConfFile.exists() || pdConfFile.lastModified() <= pdLastModified) {
                log.info("Updating {} from PD, timestamp={}, propertyCount={}",
                         PD_CONFIG_FILE_NAME, pdLastModified, configs.size());
                operation = "write PD configuration locally";
                writeYml(pdConfig);
                operation = "apply PD configuration to local properties";
                dropOverriddenMemory(configs, sources);
                PropertiesPropertySource source = new PropertiesPropertySource("pd-config", configs);
                sources.addFirst(source);
            }
            return true;
        } catch (Exception e) {
            logSyncFailure(operation, e);
            return false;
        }
    }

    /**
     * The PD-managed configuration is shared by every Store and goes in front of all
     * other property sources, so a rocksdb.total_memory_size in it would shadow the
     * budget an operator set for this Store. When one is set, leave that key out of the
     * PD source and let Spring's own precedence pick it; nothing is written back to PD.
     */
    static void dropOverriddenMemory(Properties pdConfigs, MutablePropertySources sources) {
        for (String name : MEMORY_OVERRIDE_SOURCES) {
            PropertySource<?> source = sources.get(name);
            Object value = source == null ? null : source.getProperty(MEMORY_KEY);
            if (value != null && !value.toString().trim().isEmpty()) {
                pdConfigs.remove(MEMORY_KEY);
                return;
            }
        }
    }

    private Properties getYmlConfig(String yml) {
        Yaml yaml = new Yaml(new SafeConstructor(new LoaderOptions()));
        Iterable load = yaml.loadAll(yml);
        Iterator iterator = load.iterator();
        Properties properties = new Properties();
        while (iterator.hasNext()) {
            Map<String, Object> next = (Map<String, Object>) iterator.next();
            map2Properties(next, "", properties);
        }
        return properties;
    }

    private void map2Properties(Map<String, Object> map, String prefix, Properties properties) {

        for (Map.Entry<String, Object> entry : map.entrySet()) {
            String key = entry.getKey();
            String newPrefix = StringUtils.isEmpty(prefix) ? key : prefix + "." + key;
            Object value = entry.getValue();
            if (!(value instanceof Map)) {
                properties.put(newPrefix, value);
            } else {
                map2Properties((Map<String, Object>) value, newPrefix, properties);
            }

        }
    }

    public ConfigurableApplicationContext getContext() {
        return context;
    }

    public void setContext(ConfigurableApplicationContext context) {
        this.context = context;
    }

    // private void restartBySpringBootApplication() {
    //   ApplicationArguments args = context.getBean(ApplicationArguments.class);
    //    Thread thread = new Thread(() -> {
    //        context.close();
    //        try {
    //            Thread.sleep(5000L);
    //        } catch (InterruptedException e) {
    //
    //        }
    //        StoreNodeApplication.start();
    //    });
    //    thread.setDaemon(false);
    //    thread.start();
    // }

    private void restart() throws InterruptedException, IOException {
        ProcessBuilder builder;
        String os = System.getProperty("os.name");
        if (os.toLowerCase(Locale.getDefault()).contains("win")) {
            builder = new ProcessBuilder("cmd", "/c", restartShellPath).inheritIO();
        } else {
            builder = new ProcessBuilder("sh", "-c", restartShellPath).inheritIO();
        }
        SecureRandom random = new SecureRandom();
        int sleepTime = random.nextInt(60);
        log.info("app will restart in {} seconds:", sleepTime);
        Thread.sleep(sleepTime * 1000);
        Process process = builder.start();
        log.info("Waiting for the Store restart script to exit");
        int exitStatus = process.waitFor();
        if (exitStatus != 0) {
            log.error("Store restart script exited with status {}", exitStatus);
        }
    }

    private void writeYml(String yml) throws IOException {
        FileUtils.writeStringToFile(pdConfFile, yml, Charset.defaultCharset(), false);
    }
}
