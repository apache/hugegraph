/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership. The ASF
 * licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the
 * License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hugegraph.meta;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Map;

import org.apache.hugegraph.api.filter.ExceptionFilter.HugeExceptionMapper;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.pd.client.KvClient;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.apache.hugegraph.testutil.Whitebox;
import org.apache.hugegraph.util.JsonUtil;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import jakarta.inject.Provider;
import jakarta.ws.rs.core.Response;

public class PdMetaDriverTest {

    @Test
    public void testPutFailureKeepsKeyAndCauseWithoutValue() throws Exception {
        String key = "example-metadata-key";
        String value = "example-metadata-value";
        PDException cause = new PDException(Pdpb.ErrorType.ROCKSDB_WRITE_ERROR_VALUE,
                                            "Example write failed");
        KvClient<?> client = Mockito.mock(KvClient.class);
        Mockito.when(client.put(key, value)).thenThrow(cause);
        PdMetaDriver driver = Mockito.mock(PdMetaDriver.class, Mockito.CALLS_REAL_METHODS);
        Whitebox.setInternalState(driver, "client", client);

        HugeException failure = Assert.assertThrows(HugeException.class, () -> driver.put(key, value));
        Assert.assertEquals("Failed to put 'example-metadata-key' to pd", failure.getMessage());
        Assert.assertSame(cause, failure.getCause());

        StringWriter stack = new StringWriter();
        failure.printStackTrace(new PrintWriter(stack));
        Assert.assertFalse(stack.toString().contains(value));

        HugeExceptionMapper mapper = new HugeExceptionMapper();
        Whitebox.setInternalState(mapper, "configProvider", (Provider<HugeConfig>) () -> null);
        try (Response response = mapper.toResponse(failure)) {
            Assert.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
            String body = (String) response.getEntity();
            Map<?, ?> fields = JsonUtil.fromJson(body, Map.class);
            Assert.assertEquals(failure.getMessage(), fields.get("message"));
            Assert.assertEquals(cause.toString(), fields.get("cause"));
            Assert.assertFalse(body.contains(value));
        }
    }
}
