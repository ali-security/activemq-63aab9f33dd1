/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.transport.nio;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.net.Socket;
import java.net.URI;

import javax.net.ssl.SSLContext;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.proxy.ProxyConnector;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.TransportFactorySupport;
import org.apache.activemq.transport.TransportServer;
import org.apache.activemq.transport.auto.AutoTcpTransportServer;
import org.apache.activemq.transport.auto.nio.AutoNioSslTransportFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.junit.Test;

/**
 * Verifies that every nio+ssl path the broker uses to accept connections creates
 * a {@link BrokerNIOSSLTransport}, the transport that processes the TLSv1.3
 * KeyUpdates and TLSv1.2 renegotiation requested by the clients.
 */
public class BrokerNIOSSLTransportFactoryTest {

    @Test
    public void testForBrokerReplacesOnlyTheNioSslTransportFactory() throws Exception {
        assertTrue(BrokerNIOSSLTransportFactory.forBroker(new NIOSSLTransportFactory()) instanceof BrokerNIOSSLTransportFactory);
        assertTrue(BrokerNIOSSLTransportFactory.forBroker(
            TransportFactory.findTransportFactory(new URI("nio+ssl://localhost:0"))) instanceof BrokerNIOSSLTransportFactory);

        TransportFactory tcp = new TcpTransportFactory();
        assertSame(tcp, BrokerNIOSSLTransportFactory.forBroker(tcp));
        TransportFactory nio = new NIOTransportFactory();
        assertSame(nio, BrokerNIOSSLTransportFactory.forBroker(nio));
        // subclasses create their own transports so they are left untouched
        TransportFactory autoNioSsl = new AutoNioSslTransportFactory();
        assertSame(autoNioSsl, BrokerNIOSSLTransportFactory.forBroker(autoNioSsl));
        TransportFactory brokerNioSsl = new BrokerNIOSSLTransportFactory();
        assertSame(brokerNioSsl, BrokerNIOSSLTransportFactory.forBroker(brokerNioSsl));
        assertNull(BrokerNIOSSLTransportFactory.forBroker(null));
    }

    @Test
    public void testForBrokerSharesTheSslContextOfTheReplacedFactory() throws Exception {
        NIOSSLTransportFactory replaced = new NIOSSLTransportFactory();
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(null, null, null);

        // a bind with an SslContext set updates the SSLContext of the replaced factory
        SslContext brokerSslContext = new SslContext();
        brokerSslContext.setSSLContext(sslContext);
        SslContext.setCurrentSslContext(brokerSslContext);
        TransportServer first;
        try {
            first = BrokerNIOSSLTransportFactory.forBroker(replaced).doBind(new URI("nio+ssl://localhost:0"));
        } finally {
            SslContext.setCurrentSslContext(null);
        }
        TransportServer second = null;
        try {
            assertSame(sslContext, replaced.context);
            assertSame(sslContext, ((BrokerNIOSSLTransport) ((BrokerNIOSSLTransportServer) first).createTransport(
                new Socket(), new OpenWireFormat())).sslContext);

            // a later bind without an SslContext set keeps using that SSLContext
            second = BrokerNIOSSLTransportFactory.forBroker(replaced).doBind(new URI("nio+ssl://localhost:0"));
            assertTrue(second instanceof BrokerNIOSSLTransportServer);
            assertSame(sslContext, ((BrokerNIOSSLTransport) ((BrokerNIOSSLTransportServer) second).createTransport(
                new Socket(), new OpenWireFormat())).sslContext);
            assertSame(sslContext, replaced.context);
        } finally {
            first.stop();
            if (second != null) {
                second.stop();
            }
        }
    }

    @Test
    public void testBrokerNioSslTransportFactoryCreatesBrokerTransport() throws Exception {
        BrokerNIOSSLTransportFactory factory = new BrokerNIOSSLTransportFactory();
        Transport transport = factory.createTransport(new OpenWireFormat(), new Socket(), null, null, null);
        assertTrue(transport instanceof BrokerNIOSSLTransport);
    }

    @Test
    public void testTransportFactorySupportBindsBrokerServer() throws Exception {
        TransportServer server = TransportFactorySupport.bind(null, new URI("nio+ssl://localhost:0?needClientAuth=true"));
        try {
            assertTrue(server instanceof BrokerNIOSSLTransportServer);

            BrokerNIOSSLTransportServer brokerServer = (BrokerNIOSSLTransportServer) server;
            assertTrue(brokerServer.isSslServer());
            Transport transport = brokerServer.createTransport(new Socket(), new OpenWireFormat());
            assertTrue(transport instanceof BrokerNIOSSLTransport);
            assertTrue(((BrokerNIOSSLTransport) transport).isNeedClientAuth());
            assertFalse(((BrokerNIOSSLTransport) transport).isWantClientAuth());
        } finally {
            server.stop();
        }
    }

    @Test
    public void testTransportConnectorBindsBrokerServer() throws Exception {
        BrokerService broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        TransportConnector connector = broker.addConnector("nio+ssl://localhost:0");
        broker.start();
        try {
            broker.waitUntilStarted();
            assertTrue(connector.getServer() instanceof BrokerNIOSSLTransportServer);
            assertEquals("nio+ssl", connector.getConnectUri().getScheme());
        } finally {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test
    public void testProxyConnectorBindsBrokerServer() throws Exception {
        ProxyConnector proxy = new ProxyConnector();
        proxy.setName("proxy");
        proxy.setBind(new URI("nio+ssl://localhost:0"));
        TransportServer server = proxy.getServer();
        try {
            assertTrue(server instanceof BrokerNIOSSLTransportServer);
        } finally {
            server.stop();
        }
    }

    @Test
    public void testAutoNioSslDetectedOpenWireUsesBrokerTransportFactory() throws Exception {
        TransportServer server = TransportFactorySupport.bind(null, new URI("auto+nio+ssl://localhost:0"));
        try {
            assertTrue(server instanceof AutoTcpTransportServer);
            // the transport factory used after the default (OpenWire) protocol is detected
            TransportFactory detected = ((AutoTcpTransportServer) server).findTransportFactory("", null);
            assertTrue(detected instanceof BrokerNIOSSLTransportFactory);
        } finally {
            server.stop();
        }
    }
}
