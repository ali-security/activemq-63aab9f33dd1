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

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.BrokerServiceAware;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.transport.nio.BrokerNIOSSLTransportFactory;
import org.apache.activemq.util.IOExceptionSupport;
import org.apache.activemq.util.TypedFactoryFinder;
import org.apache.activemq.util.URISupport;
import org.apache.activemq.util.URISupport.CompositeData;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;

/**
 * @author <a href="http://hiramchirino.com">Hiram Chirino</a>
 */
public class TransportFactorySupport {

    private static final String WIRE_FORMAT_OPTION = "wireFormat";

    public static TransportServer bind(BrokerService brokerService, URI location) throws IOException {
        validateFactoryKeys(location);
        TransportFactory tf = BrokerNIOSSLTransportFactory.forBroker(TransportFactory.findTransportFactory(location));
        if( brokerService!=null && tf instanceof BrokerServiceAware) {
            ((BrokerServiceAware)tf).setBrokerService(brokerService);
        }
        try {
            if( brokerService!=null ) {
                SslContext.setCurrentSslContext(brokerService.getSslContext());
            }
            return tf.doBind(location);
        } finally {
            SslContext.setCurrentSslContext(null);
        }
    }

    /**
     * Validates the keys that a transport URI hands to the FactoryFinder lookups of the
     * transports (the scheme of the URI and of every nested component and the value of any
     * wireFormat option, including prefixed ones like nested.wireFormat) so none of them
     * can escape the configured FactoryFinder directories.
     *
     * @param location the transport URI to validate
     * @throws IOException if a key of the URI is not allowed
     *
     * @see <a href="https://activemq.apache.org/security-advisories.data/CVE-2026-33227-announcement.txt">CVE-2026-33227</a>
     */
    public static void validateFactoryKeys(URI location) throws IOException {
        if (location == null) {
            return;
        }
        final Deque<URI> uris = new ArrayDeque<URI>();
        uris.push(location);
        try {
            while (!uris.isEmpty()) {
                final URI uri = uris.pop();
                TypedFactoryFinder.validateKey(uri.getScheme());

                final Map<String, String> options;
                try {
                    if (URISupport.isCompositeURI(uri) || uri.isOpaque()) {
                        // composite URIs, with or without parenthesis, are parsed into
                        // their components by the transports
                        CompositeData data = URISupport.parseComposite(uri);
                        for (URI component : data.getComponents()) {
                            uris.push(component);
                        }
                        options = data.getParameters();
                    } else {
                        options = URISupport.parseParameters(uri);
                    }
                } catch (URISyntaxException e) {
                    // the transports can not parse it either so there is nothing to look up
                    continue;
                }

                for (Map.Entry<String, String> option : options.entrySet()) {
                    final String key = option.getKey();
                    if (key != null && (key.equals(WIRE_FORMAT_OPTION) || key.endsWith("." + WIRE_FORMAT_OPTION))) {
                        TypedFactoryFinder.validateKey(option.getValue());
                    }
                }
            }
        } catch (InstantiationException e) {
            throw IOExceptionSupport.create("Invalid transport URI: " + location + ", reason: " + e.getMessage(), e);
        }
    }

}
