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
package org.apache.activemq.transport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URI;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.FactoryFinderPathTraversalTest.EscapedFactory;
import org.apache.activemq.broker.FactoryFinderPathTraversalTest.NotAFactory;
import org.apache.activemq.command.DiscoveryEvent;
import org.apache.activemq.network.DiscoveryNetworkConnector;
import org.apache.activemq.network.MulticastNetworkConnector;
import org.apache.activemq.network.NetworkBridgeConfiguration;
import org.apache.activemq.network.NetworkBridgeFactory;
import org.apache.activemq.proxy.ProxyConnector;
import org.apache.activemq.transport.discovery.DiscoveryAgent;
import org.apache.activemq.transport.discovery.DiscoveryListener;
import org.apache.activemq.transport.logwriters.CustomLogWriter;
import org.apache.activemq.transport.logwriters.DefaultLogWriter;
import org.apache.activemq.util.FactoryFinder;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.apache.activemq.util.LogWriterFinder;
import org.apache.activemq.util.TypedFactoryFinder.PathValidatingObjectFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies the transport URIs handled by the broker (transport connectors, network
 * connectors, proxy connectors and the VM transport) and the transport log writer
 * names can not be used to escape the FactoryFinder directories.
 */
public class TransportFactoryKeyPathTraversalTest {

    // META-INF/services/org/apache/activemq/test-escape is outside of the wireformat
    // directory and maps to a class implementing WireFormatFactory
    private static final String ESCAPING_WIRE_FORMAT = "../test-escape";

    private static final String SEPARATOR_REASON = "Provided key may not contain path separators";
    private static final String ESCAPE_REASON = "Provided key escapes the FactoryFinder configured directory";

    private ObjectFactory originalObjectFactory;
    private BrokerService broker;

    @Before
    public void setUp() throws Exception {
        EscapedFactory.INSTANCES.set(0);
        NotAFactory.INSTANCES.set(0);

        // Loading the broker wraps the default object factory of every FactoryFinder, use the
        // unwrapped one during the tests so only the broker side validation can stop the keys
        Class.forName(BrokerService.class.getName(), true, getClass().getClassLoader());
        originalObjectFactory = FactoryFinder.getObjectFactory();
        if (originalObjectFactory instanceof PathValidatingObjectFactory) {
            FactoryFinder.setObjectFactory(((PathValidatingObjectFactory) originalObjectFactory).getDelegate());
        }
    }

    @After
    public void tearDown() throws Exception {
        try {
            if (broker != null) {
                broker.stop();
                broker.waitUntilStopped();
            }
        } finally {
            FactoryFinder.setObjectFactory(originalObjectFactory);
        }
    }

    @Test
    public void testValidateFactoryKeysRejectsEscapingKeys() throws Exception {
        String[] uris = {
            "tcp://localhost:61616?wireFormat=../test-escape",
            "tcp://localhost:61616?wireFormat=..%5Ctest-escape",
            "tcp://localhost:61616?wireFormat=..",
            "tcp://localhost:61616?wire%46ormat=../test-escape",
            "nio://localhost:61616?transport.wireFormat=../test-escape",
            "failover:(tcp://localhost:61616?wireFormat=../test-escape)",
            "failover:tcp://localhost:61616?wireFormat=../test-escape",
            "failover:(tcp://localhost:61616)?nested.wireFormat=../test-escape",
            "static:(tcp://localhost:61616)?discovered.wireFormat=..",
            "static:(failover:(tcp://localhost:61616,tcp://localhost:61617?wireFormat=../test-escape))",
            "vm://localhost?marshal=true&wireFormat=../test-escape",
            "vm:(broker:(tcp://localhost:61616?wireFormat=../test-escape)?persistent=false)"
        };
        for (String uri : uris) {
            try {
                TransportFactorySupport.validateFactoryKeys(new URI(uri));
                fail("should have rejected " + uri);
            } catch (IOException e) {
                assertTrue("Unexpected cause for " + uri + ": " + e.getCause(),
                        e.getCause() instanceof InstantiationException);
            }
        }
    }

    @Test
    public void testValidateFactoryKeysAllowsValidKeys() throws Exception {
        String[] uris = {
            "tcp://localhost:61616",
            "tcp://localhost:61616?wireFormat=default&wireFormat.maxFrameSize=1048576",
            "nio+ssl://localhost:61616?transport.enabledProtocols=TLSv1.2",
            "auto+nio://0.0.0.0:61616?auto.protocols=default,stomp",
            "failover:(tcp://localhost:61616,tcp://localhost:61617)?randomize=false&nested.wireFormat=default",
            "failover:tcp://localhost:61616,tcp://localhost:61617",
            "static:(tcp://localhost:61616)",
            "vm://localhost?broker.persistent=false&marshal=true&wireFormat=default",
            "vm:(broker:(tcp://localhost:61616)?persistent=false)?marshal=false",
            "multicast://default?group=test"
        };
        for (String uri : uris) {
            TransportFactorySupport.validateFactoryKeys(new URI(uri));
        }
        TransportFactorySupport.validateFactoryKeys(null);
    }

    @Test
    public void testTransportConnectorPathTraversal() throws Exception {
        try {
            TransportFactorySupport.bind(null, new URI("tcp://localhost:0?wireFormat=" + ESCAPING_WIRE_FORMAT));
            fail("should have failed to bind");
        } catch (IOException e) {
            assertKeyRejected(e, SEPARATOR_REASON);
        }

        // the same validation applies to the connectors added to a broker (also through JMX)
        BrokerService brokerService = createBroker();
        try {
            brokerService.addConnector("tcp://localhost:0?wireFormat=..");
            fail("should have failed to add the connector");
        } catch (IOException e) {
            assertKeyRejected(e, ESCAPE_REASON);
        }
        try {
            brokerService.addConnector("auto://localhost:0?wireFormat=" + ESCAPING_WIRE_FORMAT);
            fail("should have failed to add the connector");
        } catch (IOException e) {
            assertKeyRejected(e, SEPARATOR_REASON);
        }

        assertEquals(0, EscapedFactory.INSTANCES.get());

        // valid keys still work
        TransportServer server = TransportFactorySupport.bind(null, new URI("tcp://localhost:0?wireFormat=default"));
        server.stop();
    }

    @Test
    public void testDiscoveryNetworkConnectorPathTraversal() throws Exception {
        final AtomicInteger failures = new AtomicInteger();
        DiscoveryNetworkConnector connector = new DiscoveryNetworkConnector(
                new URI("static:(tcp://localhost:61616)?discovered.wireFormat=" + ESCAPING_WIRE_FORMAT));
        connector.setBrokerService(new BrokerService());
        connector.setLocalUri(new URI("vm://localhost"));
        connector.setDiscoveryAgent(new RecordingDiscoveryAgent(failures));

        // a remote broker advertising an escaping wire format
        connector.onServiceAdd(new DiscoveryEvent("tcp://localhost:61617?wireFormat=" + ESCAPING_WIRE_FORMAT));
        assertEquals(1, failures.get());

        // a configured discovered.wireFormat option that escapes
        connector.onServiceAdd(new DiscoveryEvent("tcp://localhost:61618"));
        assertEquals(2, failures.get());

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testMulticastNetworkConnectorPathTraversal() throws Exception {
        MulticastNetworkConnector connector = new MulticastNetworkConnector(
                new URI("multicast://default?wireFormat=" + ESCAPING_WIRE_FORMAT));
        connector.setLocalUri(new URI("vm://localhost"));
        try {
            connector.start();
            fail("should have failed to start");
        } catch (IOException e) {
            assertKeyRejected(e, SEPARATOR_REASON);
        }
        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testNetworkBridgeLocalTransportPathTraversal() throws Exception {
        try {
            NetworkBridgeFactory.createLocalTransport(new NetworkBridgeConfiguration(),
                    new URI("vm://localhost?create=false&marshal=true&wireFormat=" + ESCAPING_WIRE_FORMAT));
            fail("should have failed to connect");
        } catch (IOException e) {
            assertKeyRejected(e, SEPARATOR_REASON);
        }
        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testProxyConnectorPathTraversal() throws Exception {
        ProxyConnector proxy = new ProxyConnector();
        proxy.setName("proxy");
        proxy.setBind(new URI("tcp://localhost:0?wireFormat=" + ESCAPING_WIRE_FORMAT));
        try {
            proxy.getServer();
            fail("should have failed to bind");
        } catch (IOException e) {
            assertKeyRejected(e, SEPARATOR_REASON);
        }

        // the remote transport is created for every accepted connection
        proxy = new ProxyConnector();
        proxy.setName("proxy");
        proxy.setRemote(new URI("tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT));
        assertCreateRemoteTransportFails(proxy, SEPARATOR_REASON);

        proxy = new ProxyConnector();
        proxy.setName("proxy");
        proxy.setRemote(new URI("failover:(tcp://localhost:61616)"));
        proxy.setLocalUri(new URI("vm://localhost?wireFormat=.."));
        assertCreateRemoteTransportFails(proxy, ESCAPE_REASON);

        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    @Test
    public void testVMTransportPathTraversal() throws Exception {
        broker = createBroker();
        broker.start();
        broker.waitUntilStarted();

        try {
            TransportFactory.connect(new URI("vm://" + broker.getBrokerName()
                    + "?create=false&marshal=true&wireFormat=" + ESCAPING_WIRE_FORMAT));
            fail("should have failed to connect");
        } catch (IOException e) {
            assertKeyRejected(e, SEPARATOR_REASON);
        }
        assertEquals(0, EscapedFactory.INSTANCES.get());

        // valid keys still work
        Transport transport = TransportFactory.connect(new URI("vm://" + broker.getBrokerName()
                + "?create=false&marshal=true&wireFormat=default"));
        transport.stop();
    }

    @Test
    public void testLogWriterFinderPathTraversal() throws Exception {
        LogWriterFinder finder = new LogWriterFinder("META-INF/services/org/apache/activemq/transport/logwriters/");

        assertLogWriterFails(finder, "../../test-escape", SEPARATOR_REASON);
        assertLogWriterFails(finder, "..\\..\\test-escape", SEPARATOR_REASON);
        assertLogWriterFails(finder, "..", ESCAPE_REASON);
        // logwriters/test-invalid maps to a class that is not a LogWriter
        assertLogWriterFails(finder, "test-invalid",
                NotAFactory.class.getName() + " is not assignable to interface " + LogWriter.class.getName());

        assertEquals(0, EscapedFactory.INSTANCES.get());
        assertEquals(0, NotAFactory.INSTANCES.get());

        // valid keys still work
        assertTrue(finder.newInstance("default") instanceof DefaultLogWriter);
        assertTrue(finder.newInstance("custom") instanceof CustomLogWriter);
    }

    private BrokerService createBroker() {
        BrokerService brokerService = new BrokerService();
        brokerService.setBrokerName("keyPathTraversal");
        brokerService.setPersistent(false);
        brokerService.setUseJmx(false);
        brokerService.setAdvisorySupport(false);
        return brokerService;
    }

    private static void assertKeyRejected(IOException e, String expectedReason) {
        Throwable cause = e.getCause();
        assertTrue("Unexpected cause: " + cause, cause instanceof InstantiationException);
        assertTrue("Unexpected message: " + cause.getMessage(), cause.getMessage().contains(expectedReason));
    }

    private static void assertCreateRemoteTransportFails(ProxyConnector proxy, String expectedReason) throws Exception {
        Method createRemoteTransport = ProxyConnector.class.getDeclaredMethod("createRemoteTransport", Transport.class);
        createRemoteTransport.setAccessible(true);
        try {
            createRemoteTransport.invoke(proxy, (Object) null);
            fail("should have failed to create the remote transport");
        } catch (InvocationTargetException e) {
            assertTrue("Unexpected exception: " + e.getCause(), e.getCause() instanceof IOException);
            assertKeyRejected((IOException) e.getCause(), expectedReason);
        }
    }

    private static void assertLogWriterFails(LogWriterFinder finder, String name, String expectedReason) throws Exception {
        try {
            finder.newInstance(name);
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertTrue("Unexpected message: " + e.getMessage(), e.getMessage().contains(expectedReason));
        }
    }

    private static class RecordingDiscoveryAgent implements DiscoveryAgent {
        private final AtomicInteger failures;

        RecordingDiscoveryAgent(AtomicInteger failures) {
            this.failures = failures;
        }

        @Override
        public void setDiscoveryListener(DiscoveryListener listener) {
        }

        @Override
        public void registerService(String name) {
        }

        @Override
        public void serviceFailed(DiscoveryEvent event) {
            failures.incrementAndGet();
        }

        @Override
        public void start() {
        }

        @Override
        public void stop() {
        }
    }
}
