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

package org.apache.hugegraph.unit.license;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;

import org.apache.hugegraph.license.MachineInfo;
import org.apache.hugegraph.testutil.Assert;
import org.junit.Assume;
import org.junit.Test;

import com.google.common.net.InetAddresses;

public class MachineInfoTest {

    private static final Pattern MAC_PATTERN = Pattern.compile(
            "^([0-9A-Fa-f]{2}[:-]){5}([0-9A-Fa-f]{2})$"
    );

    private static final MachineInfo machineInfo = new MachineInfo();

    @Test
    public void testGetIpAddressList() {
        List<String> ipAddressList = machineInfo.getIpAddress();
        Assert.assertTrue(ipAddressList.stream().allMatch(InetAddresses::isInetAddress));
        Assert.assertEquals(ipAddressList, machineInfo.getIpAddress());
    }

    @Test
    public void testGetIpAddressKeepsScopedIpv6Literals() throws Exception {
        byte[] ipv6Bytes = InetAddresses.forString("2001:db8::1").getAddress();
        InetAddress scoped = Inet6Address.getByAddress(null, ipv6Bytes, 3);
        InetAddress ipv4 = InetAddresses.forString("192.0.2.1");
        MachineInfo info = new MachineInfo() {
            @Override
            public List<InetAddress> getLocalAllInetAddress() {
                return Arrays.asList(scoped, ipv4, scoped);
            }
        };

        List<String> addresses = info.getIpAddress();
        Assert.assertEquals(Arrays.asList(scoped.getHostAddress(), ipv4.getHostAddress()), addresses);
        Assert.assertTrue(addresses.stream().allMatch(InetAddresses::isInetAddress));
        Assert.assertSame(addresses, info.getIpAddress());
    }

    @Test
    public void testGetMacAddressList() {
        List<String> macAddressList = machineInfo.getMacAddress();
        for (String mac : macAddressList) {
            Assert.assertTrue(MAC_PATTERN.matcher(mac).matches());
        }
        Assert.assertEquals(macAddressList, machineInfo.getMacAddress());
    }

    @Test
    public void testGetLocalAllInetAddress() {
        List<InetAddress> addressList = machineInfo.getLocalAllInetAddress();
        for (InetAddress address : addressList) {
            Assert.assertTrue(InetAddresses.isInetAddress(address.getHostAddress()));
            Assert.assertFalse(address.isLoopbackAddress());
            Assert.assertFalse(address.isLinkLocalAddress());
            Assert.assertFalse(address.isMulticastAddress());
        }
    }

    @Test
    public void testGetMacByInetAddress() throws Exception {
        List<InetAddress> addressList = machineInfo.getLocalAllInetAddress();
        for (InetAddress address : addressList) {
            byte[] hardwareAddress = NetworkInterface.getByInetAddress(address)
                                                     .getHardwareAddress();
            if (hardwareAddress == null) {
                Throwable exception = Assert.assertThrows(RuntimeException.class,
                                                          () -> machineInfo.getMacByInetAddress(address));
                Assert.assertFalse(exception instanceof NullPointerException);
            } else {
                String mac = machineInfo.getMacByInetAddress(address);
                Assert.assertTrue(MAC_PATTERN.matcher(mac).matches());
            }
        }
        InetAddress address = InetAddress.getByAddress(new byte[]{0, 0, 0, 0});
        Throwable exception = Assert.assertThrows(RuntimeException.class,
                                                  () -> machineInfo.getMacByInetAddress(address));
        Assert.assertFalse(exception instanceof NullPointerException);
    }

    @Test
    public void testGetMacAddressWithoutMac() throws SocketException {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        Assume.assumeTrue(NetworkInterface.getByInetAddress(loopback)
                                          .getHardwareAddress() == null);
        MachineInfo info = new MachineInfo() {
            @Override
            public List<InetAddress> getLocalAllInetAddress() {
                return Collections.singletonList(loopback);
            }
        };
        Throwable exception = Assert.assertThrows(RuntimeException.class,
                                                  () -> info.getMacByInetAddress(loopback));
        Assert.assertFalse(exception instanceof NullPointerException);
        Assert.assertEquals("Network interface has no hardware address", exception.getMessage());
        List<String> addresses = info.getMacAddress();
        Assert.assertTrue(addresses.isEmpty());
        Assert.assertSame(addresses, info.getMacAddress());
    }

    @Test
    public void testGetMacAddressSkipsMissingAndDuplicateMac() throws SocketException {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        Assume.assumeTrue(NetworkInterface.getByInetAddress(loopback)
                                          .getHardwareAddress() == null);
        InetAddress addressWithMac = null;
        for (InetAddress address : machineInfo.getLocalAllInetAddress()) {
            if (NetworkInterface.getByInetAddress(address).getHardwareAddress() != null) {
                addressWithMac = address;
                break;
            }
        }
        Assume.assumeNotNull(addressWithMac);
        InetAddress address = addressWithMac;
        MachineInfo info = new MachineInfo() {
            @Override
            public List<InetAddress> getLocalAllInetAddress() {
                return Arrays.asList(loopback, address, loopback, address);
            }
        };
        List<String> addresses = info.getMacAddress();
        Assert.assertEquals(1, addresses.size());
        Assert.assertTrue(addresses.contains(machineInfo.getMacByInetAddress(address)));
        Assert.assertSame(addresses, info.getMacAddress());
    }

    @Test
    public void testGetMacAddressRetriesAfterLookupFailure() {
        RuntimeException failure = new RuntimeException("Controlled interface enumeration failure");
        int[] attempts = {0};
        MachineInfo info = new MachineInfo() {
            @Override
            public List<InetAddress> getLocalAllInetAddress() {
                if (++attempts[0] == 1) {
                    throw failure;
                }
                return Collections.emptyList();
            }
        };
        Assert.assertSame(failure, Assert.assertThrows(RuntimeException.class, info::getMacAddress));
        List<String> addresses = info.getMacAddress();
        Assert.assertTrue(addresses.isEmpty());
        Assert.assertSame(addresses, info.getMacAddress());
        Assert.assertEquals(2, attempts[0]);
    }

    @Test
    public void testGetIpAddressRetriesAfterLookupFailure() {
        RuntimeException failure = new RuntimeException("Controlled interface enumeration failure");
        int[] attempts = {0};
        MachineInfo info = new MachineInfo() {
            @Override
            public List<InetAddress> getLocalAllInetAddress() {
                if (++attempts[0] == 1) {
                    throw failure;
                }
                return Collections.singletonList(InetAddress.getLoopbackAddress());
            }
        };
        Assert.assertSame(failure, Assert.assertThrows(RuntimeException.class, info::getIpAddress));
        List<String> addresses = info.getIpAddress();
        Assert.assertEquals(Collections.singletonList(
                InetAddress.getLoopbackAddress().getHostAddress().toLowerCase()), addresses);
        Assert.assertSame(addresses, info.getIpAddress());
        Assert.assertEquals(2, attempts[0]);
    }

    @Test
    public void testGetMacByUnboundAddressKeepsCause() throws Exception {
        // 0.0.0.0 belongs to no interface, so the interface lookup returns null
        InetAddress address = InetAddress.getByAddress(new byte[]{0, 0, 0, 0});
        Assume.assumeTrue(NetworkInterface.getByInetAddress(address) == null);
        Throwable exception = Assert.assertThrows(RuntimeException.class,
                                                  () -> machineInfo.getMacByInetAddress(address));
        Assert.assertTrue(exception.getCause() instanceof NullPointerException);
    }
}
