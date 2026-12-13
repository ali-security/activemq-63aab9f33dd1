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
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

import java.io.FileInputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.security.KeyStore;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.HandshakeCompletedEvent;
import javax.net.ssl.HandshakeCompletedListener;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;

import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies that the transport the auto+nio+ssl connector uses to detect the
 * protocol of a new connection processes the TLSv1.3 KeyUpdates and the TLSv1.2
 * renegotiation a client starts before it sent enough bytes to detect the protocol.
 */
public class AutoInitNioSSLTransportHandshakeUpdateTest {

    private static final String KEYSTORE_TYPE = "jks";
    private static final String PASSWORD = "password";
    private static final String SERVER_KEYSTORE = "src/test/resources/server.keystore";
    private static final String TRUST_KEYSTORE = "src/test/resources/client.keystore";

    private ExecutorService executor;
    private ServerSocketChannel serverChannel;
    private SocketChannel acceptedChannel;
    private SSLSocket client;
    private AutoInitNioSSLTransport transport;

    @Before
    public void setUp() throws Exception {
        executor = Executors.newCachedThreadPool();
        serverChannel = ServerSocketChannel.open();
        serverChannel.socket().bind(new InetSocketAddress("localhost", 0));
    }

    @After
    public void tearDown() throws Exception {
        if (transport != null) {
            transport.stop();
        }
        if (client != null) {
            client.close();
        }
        if (acceptedChannel != null) {
            acceptedChannel.close();
        }
        serverChannel.close();
        executor.shutdownNow();
    }

    @Test(timeout = 60000)
    public void testKeyUpdatesBeforeProtocolDetectionTlsv13() throws Exception {
        startDetection("TLSv1.3");

        // Run a bunch of key updates before sending any data, each one
        // asks the server to send a KeyUpdate back
        for (int i = 0; i < 10; i++) {
            client.startHandshake();
        }

        // the KeyUpdates are read before the data that allows to detect the protocol
        sendProtocolBytes();
        assertTrue("protocol bytes were not read", Wait.waitFor(new Wait.Condition() {
            @Override
            public boolean isSatisified() throws Exception {
                transport.serviceRead();
                return transport.getReadSize().get() >= 8;
            }
        }, 10000, 10));

        // the server must not be left owing the KeyUpdate responses
        HandshakeStatus status = getHandshakeStatus();
        assertNotEquals(HandshakeStatus.NEED_WRAP, status);
        assertNotEquals(HandshakeStatus.NEED_TASK, status);
        assertEquals(8, transport.getReadData().length);
    }

    @Test(timeout = 60000)
    public void testRenegotiationBeforeProtocolDetectionTlsv12() throws Exception {
        startDetection("TLSv1.2");

        final CountDownLatch renegotiated = new CountDownLatch(1);
        client.addHandshakeCompletedListener(new HandshakeCompletedListener() {
            @Override
            public void handshakeCompleted(HandshakeCompletedEvent event) {
                renegotiated.countDown();
            }
        });

        // start a full renegotiation before sending any data, the client
        // reads the handshake messages of the server in the background
        client.startHandshake();
        executor.submit(new Callable<Integer>() {
            @Override
            public Integer call() throws Exception {
                return client.getInputStream().read();
            }
        });

        assertTrue("renegotiation did not complete", Wait.waitFor(new Wait.Condition() {
            @Override
            public boolean isSatisified() throws Exception {
                transport.serviceRead();
                return renegotiated.getCount() == 0;
            }
        }, 10000, 10));

        // the protocol can still be detected once the renegotiation is complete
        sendProtocolBytes();
        assertTrue("protocol bytes were not read", Wait.waitFor(new Wait.Condition() {
            @Override
            public boolean isSatisified() throws Exception {
                transport.serviceRead();
                return transport.getReadSize().get() >= 8;
            }
        }, 10000, 10));

        HandshakeStatus status = getHandshakeStatus();
        assertNotEquals(HandshakeStatus.NEED_WRAP, status);
        assertNotEquals(HandshakeStatus.NEED_TASK, status);
        assertEquals(8, transport.getReadData().length);
    }

    private void startDetection(String protocol) throws Exception {
        client = (SSLSocket) createSslContext(null, TRUST_KEYSTORE).getSocketFactory().createSocket(
            "localhost", serverChannel.socket().getLocalPort());
        client.setEnabledProtocols(new String[] {protocol});
        acceptedChannel = serverChannel.accept();

        transport = new AutoInitNioSSLTransport(new OpenWireFormat(), acceptedChannel.socket());
        transport.setSslContext(createSslContext(SERVER_KEYSTORE, TRUST_KEYSTORE));
        transport.setEnabledProtocols(new String[] {protocol});

        // the client and the server handshake concurrently
        Future<?> clientHandshake = executor.submit(new Callable<Void>() {
            @Override
            public Void call() throws Exception {
                client.startHandshake();
                return null;
            }
        });
        transport.start();
        clientHandshake.get(10, TimeUnit.SECONDS);

        assertEquals(protocol, client.getSession().getProtocol());
    }

    private void sendProtocolBytes() throws Exception {
        OutputStream out = client.getOutputStream();
        out.write(new byte[] {0, 0, 0, 0, 1, 2, 3, 4});
        out.flush();
    }

    private HandshakeStatus getHandshakeStatus() throws Exception {
        Field field = NIOSSLTransport.class.getDeclaredField("handshakeStatus");
        field.setAccessible(true);
        return (HandshakeStatus) field.get(transport);
    }

    private static SSLContext createSslContext(String keyStorePath, String trustStorePath) throws Exception {
        KeyManagerFactory kmf = null;
        if (keyStorePath != null) {
            kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(loadKeyStore(keyStorePath), PASSWORD.toCharArray());
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(loadKeyStore(trustStorePath));

        SSLContext context = SSLContext.getInstance("TLS");
        context.init(kmf != null ? kmf.getKeyManagers() : null, tmf.getTrustManagers(), null);
        return context;
    }

    private static KeyStore loadKeyStore(String path) throws Exception {
        KeyStore keyStore = KeyStore.getInstance(KEYSTORE_TYPE);
        InputStream in = new FileInputStream(path);
        try {
            keyStore.load(in, PASSWORD.toCharArray());
        } finally {
            in.close();
        }
        return keyStore;
    }
}
