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
package org.apache.activemq.transport.stomp;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import javax.jms.Connection;
import javax.jms.JMSException;
import javax.jms.MessageProducer;
import javax.jms.Session;

import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.junit.Test;

/**
 * Verifies the transformation header of a STOMP SUBSCRIBE frame can not be used to
 * escape the frame translator directory when the broker is running.
 */
public class StompTransformationPathTraversalTest extends StompTestSupport {

    // META-INF/services/org/apache/activemq/transport/stomp-escape is outside of the
    // frame translator directory and can only be reached with a path traversal key
    private static final String ESCAPING_TRANSFORMATION = "../stomp-escape";

    private Connection connection;
    private Session session;

    @Override
    public void setUp() throws Exception {
        EscapedFrameTranslator.INSTANCES.set(0);
        super.setUp();

        stompConnect();

        connection = cf.createConnection("system", "manager");
        session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        connection.start();
    }

    @Override
    public void tearDown() throws Exception {
        try {
            connection.close();
        } catch (Exception e) {
            // the connection may already be closed
        } finally {
            super.tearDown();
        }
    }

    @Test(timeout = 60000)
    public void testTransformationPathTraversal() throws Exception {
        MessageProducer producer = session.createProducer(new ActiveMQQueue("USERS." + getQueueName()));
        producer.send(session.createTextMessage("Hello World"));

        String frame = "CONNECT\n" + "login:system\n" + "passcode:manager\n\n" + Stomp.NULL;
        stompConnection.sendFrame(frame);

        frame = stompConnection.receiveFrame();
        assertTrue(frame.startsWith("CONNECTED"));

        frame = "SUBSCRIBE\n" + "destination:/queue/USERS." + getQueueName() + "\n" + "ack:auto" + "\n"
                + "transformation:" + ESCAPING_TRANSFORMATION + "\n\n" + Stomp.NULL;
        stompConnection.sendFrame(frame);

        // the message is still delivered with the default translator
        frame = stompConnection.receiveFrame();
        assertTrue(frame.startsWith("MESSAGE"));
        assertTrue(frame.contains("Hello World"));
        assertFalse(frame.contains(EscapedFrameTranslator.HEADER));

        // the escaping translator was never created
        assertEquals(0, EscapedFrameTranslator.INSTANCES.get());
    }

    /**
     * Only reachable with a path traversal key, marks the frames it converts.
     */
    public static class EscapedFrameTranslator extends LegacyFrameTranslator {
        static final String HEADER = "escaped-frame-translator";
        static final AtomicInteger INSTANCES = new AtomicInteger();

        public EscapedFrameTranslator() {
            INSTANCES.incrementAndGet();
        }

        @Override
        public StompFrame convertMessage(ProtocolConverter converter, ActiveMQMessage message)
                throws IOException, JMSException {
            StompFrame frame = super.convertMessage(converter, message);
            frame.getHeaders().put(HEADER, "true");
            return frame;
        }
    }
}
