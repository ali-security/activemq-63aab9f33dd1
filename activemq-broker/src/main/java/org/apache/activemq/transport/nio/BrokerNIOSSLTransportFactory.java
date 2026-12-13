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

import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;

import javax.net.ServerSocketFactory;
import javax.net.ssl.SSLEngine;

import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.TransportServer;
import org.apache.activemq.transport.tcp.TcpTransport;
import org.apache.activemq.transport.tcp.TcpTransport.InitBuffer;
import org.apache.activemq.transport.tcp.TcpTransportServer;
import org.apache.activemq.wireformat.WireFormat;

/**
 * The nio+ssl {@link NIOSSLTransportFactory} used by the broker to accept
 * connections, the accepted connections use a {@link BrokerNIOSSLTransport}.
 *
 * @see <a href="https://activemq.apache.org/security-advisories.data/CVE-2026-39304-announcement.txt">CVE-2026-39304</a>
 */
public class BrokerNIOSSLTransportFactory extends NIOSSLTransportFactory {

    // The nio+ssl factory this factory replaces, its SSLContext is shared so the
    // binds keep using the SSLContext of the previous binds as the replaced factory did
    private final NIOSSLTransportFactory replaced;

    public BrokerNIOSSLTransportFactory() {
        this(null);
    }

    private BrokerNIOSSLTransportFactory(NIOSSLTransportFactory replaced) {
        this.replaced = replaced;
    }

    /**
     * Returns the factory the broker uses to accept connections for the given
     * transport factory: the nio+ssl {@link NIOSSLTransportFactory} is replaced by a
     * {@link BrokerNIOSSLTransportFactory}, any other factory is returned as is.
     *
     * @param transportFactory the transport factory found for a transport URI
     * @return the transport factory to use on the broker side
     */
    public static TransportFactory forBroker(TransportFactory transportFactory) {
        if (transportFactory != null && transportFactory.getClass() == NIOSSLTransportFactory.class) {
            return new BrokerNIOSSLTransportFactory((NIOSSLTransportFactory) transportFactory);
        }
        return transportFactory;
    }

    @Override
    public TransportServer doBind(URI location) throws IOException {
        if (replaced == null) {
            return super.doBind(location);
        }

        context = replaced.context;
        try {
            return super.doBind(location);
        } finally {
            replaced.context = context;
        }
    }

    @Override
    protected TcpTransportServer createTcpTransportServer(URI location, ServerSocketFactory serverSocketFactory) throws IOException, URISyntaxException {
        return new BrokerNIOSSLTransportServer(context, this, location, serverSocketFactory);
    }

    @Override
    public TcpTransport createTransport(WireFormat wireFormat, Socket socket,
            SSLEngine engine, InitBuffer initBuffer, ByteBuffer inputBuffer)
            throws IOException {
        return new BrokerNIOSSLTransport(wireFormat, socket, engine, initBuffer, inputBuffer);
    }
}
