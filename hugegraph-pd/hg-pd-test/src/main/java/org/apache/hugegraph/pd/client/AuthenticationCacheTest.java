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

package org.apache.hugegraph.pd.client;

import java.lang.reflect.Field;

import org.apache.hugegraph.pd.client.interceptor.Authentication;
import org.apache.hugegraph.pd.common.Cache;
import org.apache.hugegraph.pd.common.Consts;
import org.apache.hugegraph.pd.grpc.PDGrpc;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;

public class AuthenticationCacheTest {

    @Test
    @SuppressWarnings("unchecked")
    public void usesTokenFromSingleCacheLookup() throws Exception {
        String user = "test-user";
        String authority = "fixture-authority";
        String token = "fixture-token";
        Cache<String> cache = Mockito.mock(Cache.class);
        Mockito.when(cache.get(user)).thenReturn(token).thenReturn(null);

        Field field = Authentication.class.getDeclaredField("cache");
        field.setAccessible(true);
        Object original = field.get(null);
        field.set(null, cache);
        try {
            Channel channel = Mockito.mock(Channel.class);
            var method = PDGrpc.getGetMembersMethod();
            ClientCall<Pdpb.GetMembersRequest, Pdpb.GetMembersResponse> delegate =
                    Mockito.mock(ClientCall.class);
            Mockito.when(channel.newCall(method, CallOptions.DEFAULT)).thenReturn(delegate);

            var listener = new ClientCall.Listener<Pdpb.GetMembersResponse>() {
            };
            var headers = new Metadata();
            var call = new Authentication(user, authority).interceptCall(
                    method, CallOptions.DEFAULT, channel);
            call.start(listener, headers);

            Assert.assertEquals(authority, headers.get(Consts.CREDENTIAL_KEY));
            Assert.assertEquals(token, headers.get(Consts.TOKEN_KEY));
            Mockito.verify(cache).get(user);
        } finally {
            field.set(null, original);
        }
    }
}
