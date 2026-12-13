/*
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
package org.apache.activemq.util;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.zip.DeflaterOutputStream;

import javax.jms.MessageFormatException;

import org.apache.activemq.command.ActiveMQBytesMessage;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.Message;
import org.apache.activemq.openwire.OpenWireFormat;
import org.junit.Test;

public class MarshalledMessageValidatorTest {

    private static final String REMAINING_ERROR = "Read is greater than remaining available data in the stream";

    @Test
    public void testValidPropertiesPass() throws Exception {
        ActiveMQMessage message = new ActiveMQMessage();
        message.setBooleanProperty("boolean", true);
        message.setByteProperty("byte", (byte) 1);
        message.setShortProperty("short", (short) 2);
        message.setIntProperty("int", 3);
        message.setLongProperty("long", 4L);
        message.setFloatProperty("float", 5.5f);
        message.setDoubleProperty("double", 6.5d);
        message.setObjectProperty("char", 'c');
        message.setStringProperty("string", "value");
        message.setStringProperty("empty", "");
        message.setStringProperty("unicode", "\u03a9\u4e2d\ud83d\ude03");
        // Long enough to be marshalled as a BIG_STRING_TYPE
        message.setStringProperty("bigString", repeat('x', Short.MAX_VALUE));
        message.setObjectProperty("null", null);
        Map<String, Object> nested = new HashMap<>();
        nested.put("list", Arrays.<Object>asList("inner", 1, null, new HashMap<String, Object>()));
        nested.put("bigString", repeat('y', Short.MAX_VALUE));
        message.setObjectProperty("map", nested);
        message.setObjectProperty("list", new ArrayList<>(Arrays.<Object>asList(nested, "text", 2L)));
        message.beforeMarshall(null);

        MarshalledMessageValidator.validate(message);

        // and after a round trip through the wire format
        MarshalledMessageValidator.validate(roundTrip(message));
    }

    @Test
    public void testValidMarshalledPrimitiveMapPasses() throws Exception {
        Map<String, Object> map = new HashMap<>();
        map.put("bytes", new byte[] {1, 2, 3});
        map.put("emptyBytes", new byte[0]);
        map.put("utf8", new org.fusesource.hawtbuf.UTF8Buffer("buffer"));
        map.put("map", new HashMap<String, Object>());
        map.put("list", new ArrayList<>());

        MarshalledMessageValidator.validate(propertiesMessage(marshal(map)));
    }

    @Test
    public void testNullOrEmptyPropertiesPass() throws Exception {
        MarshalledMessageValidator.validate(new ActiveMQMessage());
        MarshalledMessageValidator.validate(propertiesMessage(new byte[0]));

        // A negative size is a null map
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(-1);
        MarshalledMessageValidator.validate(propertiesMessage(bytes.toByteArray()));

        MarshalledMessageValidator.validate(null);
    }

    @Test
    public void testCorruptPropertiesRejected() throws Exception {
        ActiveMQMessage message = new ActiveMQMessage();
        message.setProperty("test", "test");

        // marshal the properties and corrupt the buffer
        message.beforeMarshall(null);
        ByteSequenceData.writeIntBig(message.getMarshalledProperties(), 100000);

        assertRejected(message, REMAINING_ERROR);
    }

    @Test
    public void testHugeMapSizeRejected() throws Exception {
        // Declare Integer.MAX_VALUE entries but only provide a single one. Unmarshalling
        // this pre-sizes a HashMap for Integer.MAX_VALUE entries before reading the data
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(Integer.MAX_VALUE);
        out.writeUTF("a");
        out.writeByte(MarshallingSupport.NULL);
        assertRejected(propertiesMessage(bytes.toByteArray()), REMAINING_ERROR);

        bytes = new ByteArrayOutputStream();
        out = new DataOutputStream(bytes);
        out.writeInt(1024 * 1024);
        out.writeUTF("key");
        out.writeByte(MarshallingSupport.INTEGER_TYPE);
        out.writeInt(1);
        assertRejected(propertiesMessage(bytes.toByteArray()), REMAINING_ERROR);
    }

    @Test
    public void testMapSizeMustFitRemainingData() throws Exception {
        // two entries with an empty key and a null value is the smallest possible encoding
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(2);
        out.writeUTF("");
        out.writeByte(MarshallingSupport.NULL);
        out.writeUTF("");
        out.writeByte(MarshallingSupport.NULL);
        MarshalledMessageValidator.validate(propertiesMessage(bytes.toByteArray()));

        // the same data can't hold three entries
        bytes = new ByteArrayOutputStream();
        out = new DataOutputStream(bytes);
        out.writeInt(3);
        out.writeUTF("");
        out.writeByte(MarshallingSupport.NULL);
        out.writeUTF("");
        out.writeByte(MarshallingSupport.NULL);
        assertRejected(propertiesMessage(bytes.toByteArray()), REMAINING_ERROR);
    }

    @Test
    public void testHugeKeyLengthRejected() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(1);
        out.writeShort(0xFFFF);
        out.writeBytes("key");
        out.writeByte(MarshallingSupport.NULL);
        assertRejected(propertiesMessage(bytes.toByteArray()), REMAINING_ERROR);
    }

    @Test
    public void testHugeStringLengthRejected() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = mapWithSingleKey(bytes);
        out.writeByte(MarshallingSupport.STRING_TYPE);
        out.writeShort(0xFFFF);
        out.writeBytes("value");
        assertRejected(propertiesMessage(bytes.toByteArray()), REMAINING_ERROR);
    }

    @Test
    public void testHugeBigStringLengthRejected() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = mapWithSingleKey(bytes);
        out.writeByte(MarshallingSupport.BIG_STRING_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("value");
        assertRejected(propertiesMessage(bytes.toByteArray()), REMAINING_ERROR);
    }

    @Test
    public void testHugeByteArrayLengthRejected() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = mapWithSingleKey(bytes);
        out.writeByte(MarshallingSupport.BYTE_ARRAY_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.write(new byte[] {1, 2, 3});
        assertRejected(propertiesMessage(bytes.toByteArray()), REMAINING_ERROR);
    }

    @Test
    public void testHugeListSizeRejected() throws Exception {
        // Unmarshalling this pre-sizes an ArrayList for Integer.MAX_VALUE elements
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = mapWithSingleKey(bytes);
        out.writeByte(MarshallingSupport.LIST_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.writeByte(MarshallingSupport.NULL);
        assertRejected(propertiesMessage(bytes.toByteArray()), REMAINING_ERROR);
    }

    @Test
    public void testHugeNestedMapSizeRejected() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = mapWithSingleKey(bytes);
        out.writeByte(MarshallingSupport.MAP_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.writeUTF("a");
        out.writeByte(MarshallingSupport.NULL);
        assertRejected(propertiesMessage(bytes.toByteArray()), REMAINING_ERROR);
    }

    @Test
    public void testMaxDepth() throws Exception {
        // lists nested up to the max depth are allowed
        MarshalledMessageValidator.validate(propertiesMessage(nestedLists(MarshalledMessageValidator.MAX_DEPTH)));

        // one more level is not
        assertRejected(propertiesMessage(nestedLists(MarshalledMessageValidator.MAX_DEPTH + 1)),
                "Max unmarshaling depth: 127 exceeded, depth: 128");

        // deep enough nesting to exhaust the stack when unmarshalled
        assertRejected(propertiesMessage(nestedLists(100000)),
                "Max unmarshaling depth: 127 exceeded, depth: 128");
        assertRejected(propertiesMessage(nestedMaps(100000)),
                "Max unmarshaling depth: 127 exceeded, depth: 128");
    }

    @Test
    public void testUnknownTypeRejected() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = mapWithSingleKey(bytes);
        out.writeByte(99);
        out.writeInt(1);
        assertRejected(propertiesMessage(bytes.toByteArray()), "Unknown primitive type: 99");
    }

    @Test
    public void testTruncatedDataRejected() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = mapWithSingleKey(bytes);
        out.writeByte(MarshallingSupport.LONG_TYPE);
        out.writeInt(1);
        assertRejected(propertiesMessage(bytes.toByteArray()), null);

        bytes = new ByteArrayOutputStream();
        out = new DataOutputStream(bytes);
        out.writeInt(2);
        out.writeUTF("a");
        out.writeByte(MarshallingSupport.NULL);
        assertRejected(propertiesMessage(bytes.toByteArray()), null);
    }

    @Test
    public void testValidMapBodyPasses() throws Exception {
        ActiveMQMapMessage message = new ActiveMQMapMessage();
        message.setBoolean("boolean", true);
        message.setByte("byte", (byte) 2);
        message.setShort("short", (short) 3);
        message.setChar("char", 'x');
        message.setInt("int", 4);
        message.setLong("long", 5L);
        message.setFloat("float", 6.5f);
        message.setDouble("double", 7.5d);
        message.setString("string", "value");
        message.setString("bigString", repeat('z', Short.MAX_VALUE));
        message.setBytes("bytes", new byte[] {8, 9});
        message.setObject("nullable", null);
        Map<String, Object> nested = new HashMap<>();
        nested.put("list", Arrays.<Object>asList("inner", 1, null));
        message.setObject("nested", nested);
        message.setStringProperty("property", "value");
        message.storeContentAndClear();
        message.beforeMarshall(null);

        MarshalledMessageValidator.validate(message);
        MarshalledMessageValidator.validate(roundTrip(message));
    }

    @Test
    public void testCorruptMapBodyRejected() throws Exception {
        ActiveMQMapMessage message = new ActiveMQMapMessage();
        message.setString("test", "test");

        // store and corrupt the buffer
        message.storeContentAndClear();
        ByteSequenceData.writeIntBig(message.getContent(), 1000);

        assertRejected(message, REMAINING_ERROR);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(Integer.MAX_VALUE);
        out.writeUTF("a");
        out.writeByte(MarshallingSupport.NULL);
        ActiveMQMapMessage crafted = new ActiveMQMapMessage();
        crafted.setContent(new ByteSequence(bytes.toByteArray()));
        assertRejected(crafted, REMAINING_ERROR);
    }

    @Test
    public void testValidTextBodyPasses() throws Exception {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setText("content \u03a9\u4e2d\ud83d\ude03");
        message.storeContentAndClear();
        MarshalledMessageValidator.validate(message);
        MarshalledMessageValidator.validate(roundTrip(message));

        ActiveMQTextMessage large = new ActiveMQTextMessage();
        large.setText(repeat('t', 100000));
        large.storeContentAndClear();
        MarshalledMessageValidator.validate(large);

        // null text
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(-1);
        ActiveMQTextMessage nullText = new ActiveMQTextMessage();
        nullText.setContent(new ByteSequence(bytes.toByteArray()));
        MarshalledMessageValidator.validate(nullText);
        assertNull(nullText.getText());
    }

    @Test
    public void testCorruptTextBodyRejected() throws Exception {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setText("content");

        // store and corrupt the buffer
        message.storeContentAndClear();
        ByteSequenceData.writeIntBig(message.getContent(), 1000);

        assertRejected(message, REMAINING_ERROR);

        // Unmarshalling this allocates byte and char arrays of Integer.MAX_VALUE
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("<books/>");
        ActiveMQTextMessage crafted = new ActiveMQTextMessage();
        crafted.setContent(new ByteSequence(bytes.toByteArray()));
        assertRejected(crafted, REMAINING_ERROR);
    }

    @Test
    public void testValidStreamBodyPasses() throws Exception {
        ActiveMQStreamMessage message = new ActiveMQStreamMessage();
        message.writeBoolean(true);
        message.writeByte((byte) 1);
        message.writeShort((short) 2);
        message.writeChar('c');
        message.writeInt(3);
        message.writeLong(4L);
        message.writeFloat(5.5f);
        message.writeDouble(6.5d);
        message.writeString("value");
        message.writeString(repeat('s', Short.MAX_VALUE));
        message.writeString(null);
        message.writeBytes("Test".getBytes());
        message.writeBytes(new byte[0]);
        message.writeObject(null);
        message.reset();

        MarshalledMessageValidator.validate(message);
        MarshalledMessageValidator.validate(roundTrip(message));

        assertTrue(message.readBoolean());
        assertEquals(1, message.readByte());
    }

    @Test
    public void testCorruptStreamBodyRejected() throws Exception {
        ActiveMQStreamMessage message = new ActiveMQStreamMessage();
        message.writeBytes("Test".getBytes());

        // store and corrupt the buffer
        message.reset();
        ByteSequenceData.writeIntBig(message.getContent(), 1000000);

        assertRejected(message, null);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(MarshallingSupport.INTEGER_TYPE);
        out.writeInt(1);
        out.writeByte(MarshallingSupport.BYTE_ARRAY_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.write(new byte[] {1, 2, 3});
        assertRejected(streamMessage(bytes.toByteArray()), REMAINING_ERROR);

        bytes = new ByteArrayOutputStream();
        out = new DataOutputStream(bytes);
        out.writeByte(MarshallingSupport.BIG_STRING_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("value");
        assertRejected(streamMessage(bytes.toByteArray()), REMAINING_ERROR);

        bytes = new ByteArrayOutputStream();
        out = new DataOutputStream(bytes);
        out.writeByte(MarshallingSupport.STRING_TYPE);
        out.writeShort(0xFFFF);
        out.writeBytes("value");
        assertRejected(streamMessage(bytes.toByteArray()), REMAINING_ERROR);
    }

    @Test
    public void testValidCompressedBodiesPass() throws Exception {
        ActiveMQMapMessage map = new ActiveMQMapMessage();
        map.setString("string", "value");
        map.setString("bigString", repeat('m', Short.MAX_VALUE));
        map.setBytes("bytes", new byte[] {1, 2, 3});
        map.setInt("int", 42);
        Map<String, Object> nested = new HashMap<>();
        nested.put("list", Arrays.<Object>asList("inner", 1, null, new HashMap<String, Object>()));
        map.setObject("nested", nested);
        map.compress();
        assertTrue(map.isCompressed());
        MarshalledMessageValidator.validate(map);
        ActiveMQMapMessage receivedMap = (ActiveMQMapMessage) roundTrip(map);
        assertTrue(receivedMap.isCompressed());
        MarshalledMessageValidator.validate(receivedMap);
        assertEquals("value", receivedMap.getString("string"));
        assertEquals(42, receivedMap.getInt("int"));

        ActiveMQTextMessage text = new ActiveMQTextMessage();
        text.setText(repeat('t', 100000) + "Ω中😃");
        text.compress();
        assertTrue(text.isCompressed());
        MarshalledMessageValidator.validate(text);
        ActiveMQTextMessage receivedText = (ActiveMQTextMessage) roundTrip(text);
        assertTrue(receivedText.isCompressed());
        MarshalledMessageValidator.validate(receivedText);
        assertEquals(repeat('t', 100000) + "Ω中😃", receivedText.getText());

        ActiveMQStreamMessage stream = new ActiveMQStreamMessage();
        stream.writeBoolean(true);
        stream.writeInt(3);
        stream.writeString("value");
        stream.writeString(repeat('s', Short.MAX_VALUE));
        stream.writeBytes("Test".getBytes());
        stream.writeObject(null);
        stream.compress();
        assertTrue(stream.isCompressed());
        MarshalledMessageValidator.validate(stream);
        ActiveMQStreamMessage receivedStream = (ActiveMQStreamMessage) roundTrip(stream);
        assertTrue(receivedStream.isCompressed());
        MarshalledMessageValidator.validate(receivedStream);
        receivedStream.reset();
        assertTrue(receivedStream.readBoolean());
        assertEquals(3, receivedStream.readInt());
        assertEquals("value", receivedStream.readString());

        byte[] payload = repeat('b', 50000).getBytes();
        ActiveMQBytesMessage bytes = new ActiveMQBytesMessage();
        bytes.writeBytes(payload);
        bytes.compress();
        assertTrue(bytes.isCompressed());
        MarshalledMessageValidator.validate(bytes);
        ActiveMQBytesMessage receivedBytes = (ActiveMQBytesMessage) roundTrip(bytes);
        assertTrue(receivedBytes.isCompressed());
        MarshalledMessageValidator.validate(receivedBytes);
        receivedBytes.reset();
        assertEquals(payload.length, receivedBytes.getBodyLength());
        byte[] read = new byte[payload.length];
        assertEquals(payload.length, receivedBytes.readBytes(read));
        assertArrayEquals(payload, read);

        // an empty compressed bytes body
        ActiveMQBytesMessage empty = new ActiveMQBytesMessage();
        empty.writeBytes(new byte[0]);
        empty.compress();
        MarshalledMessageValidator.validate(empty);
    }

    @Test
    public void testHugeCompressedMapSizeRejected() throws Exception {
        // Declare Integer.MAX_VALUE entries but only provide a single one. Inflating and
        // unmarshalling this pre-sizes a HashMap for Integer.MAX_VALUE entries
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(Integer.MAX_VALUE);
        out.writeUTF("a");
        out.writeByte(MarshallingSupport.NULL);
        assertRejected(compressed(new ActiveMQMapMessage(), bytes.toByteArray()), REMAINING_ERROR);

        bytes = new ByteArrayOutputStream();
        out = new DataOutputStream(bytes);
        out.writeInt(1024 * 1024);
        out.writeUTF("key");
        out.writeByte(MarshallingSupport.INTEGER_TYPE);
        out.writeInt(1);
        assertRejected(compressed(new ActiveMQMapMessage(), bytes.toByteArray()), REMAINING_ERROR);

        // nested inside the inflated body
        bytes = new ByteArrayOutputStream();
        out = mapWithSingleKey(bytes);
        out.writeByte(MarshallingSupport.LIST_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.writeByte(MarshallingSupport.NULL);
        assertRejected(compressed(new ActiveMQMapMessage(), bytes.toByteArray()), REMAINING_ERROR);

        bytes = new ByteArrayOutputStream();
        out = mapWithSingleKey(bytes);
        out.writeByte(MarshallingSupport.BYTE_ARRAY_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.write(new byte[] {1, 2, 3});
        assertRejected(compressed(new ActiveMQMapMessage(), bytes.toByteArray()), REMAINING_ERROR);

        // deep enough nesting to exhaust the stack when inflated and unmarshalled
        assertRejected(compressed(new ActiveMQMapMessage(), nestedLists(100000)),
                "Max unmarshaling depth: 127 exceeded, depth: 128");
    }

    @Test
    public void testHugeCompressedTextLengthRejected() throws Exception {
        // Inflating and unmarshalling this allocates byte and char arrays of Integer.MAX_VALUE
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("text");
        assertRejected(compressed(new ActiveMQTextMessage(), bytes.toByteArray()), REMAINING_ERROR);

        // the declared length must fit the inflated data exactly
        bytes = new ByteArrayOutputStream();
        out = new DataOutputStream(bytes);
        out.writeInt(5);
        out.writeBytes("text");
        assertRejected(compressed(new ActiveMQTextMessage(), bytes.toByteArray()), REMAINING_ERROR);

        bytes = new ByteArrayOutputStream();
        out = new DataOutputStream(bytes);
        out.writeInt(4);
        out.writeBytes("text");
        ActiveMQTextMessage valid = compressed(new ActiveMQTextMessage(), bytes.toByteArray());
        MarshalledMessageValidator.validate(valid);
        assertEquals("text", valid.getText());

        // properties are never compressed
        ByteArrayOutputStream properties = new ByteArrayOutputStream();
        new DataOutputStream(properties).writeInt(Integer.MAX_VALUE);
        ActiveMQTextMessage message = compressed(new ActiveMQTextMessage(), bytes.toByteArray());
        message.setMarshalledProperties(new ByteSequence(properties.toByteArray()));
        assertRejected(message, REMAINING_ERROR);
    }

    @Test
    public void testHugeCompressedStreamLengthRejected() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(MarshallingSupport.INTEGER_TYPE);
        out.writeInt(1);
        out.writeByte(MarshallingSupport.BYTE_ARRAY_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.write(new byte[] {1, 2, 3});
        assertRejected(compressed(new ActiveMQStreamMessage(), bytes.toByteArray()), REMAINING_ERROR);

        bytes = new ByteArrayOutputStream();
        out = new DataOutputStream(bytes);
        out.writeByte(MarshallingSupport.BIG_STRING_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("value");
        assertRejected(compressed(new ActiveMQStreamMessage(), bytes.toByteArray()), REMAINING_ERROR);

        bytes = new ByteArrayOutputStream();
        out = new DataOutputStream(bytes);
        out.writeByte(MarshallingSupport.MAP_TYPE);
        out.writeInt(Integer.MAX_VALUE);
        out.writeUTF("a");
        out.writeByte(MarshallingSupport.NULL);
        assertRejected(compressed(new ActiveMQStreamMessage(), bytes.toByteArray()), REMAINING_ERROR);
    }

    @Test
    public void testHugeCompressedBytesLengthRejected() throws Exception {
        // Inflating this allocates a buffer of the declared Integer.MAX_VALUE length
        assertRejected(compressedBytes(Integer.MAX_VALUE, new byte[] {1, 2, 3}),
                "Inflated message body is larger than the allowed size");

        // without the size limit the declared length still has to fit the inflated data
        final ActiveMQBytesMessage unlimited = compressedBytes(Integer.MAX_VALUE, new byte[] {1, 2, 3});
        MessageFormatException e = assertThrows(MessageFormatException.class,
                () -> MarshalledMessageValidator.validate(unlimited, Long.MAX_VALUE));
        assertTrue(e.getMessage(), e.getMessage().contains(REMAINING_ERROR));

        assertRejected(compressedBytes(1000, new byte[10]), REMAINING_ERROR);
        assertRejected(compressedBytes(-1, new byte[10]), "Invalid compressed message body length: -1");

        // the declared length can be up to the inflated size
        MarshalledMessageValidator.validate(compressedBytes(10, new byte[10]));
        MarshalledMessageValidator.validate(compressedBytes(5, new byte[10]));
        MarshalledMessageValidator.validate(compressedBytes(0, new byte[0]));

        // too short to hold the declared length
        ActiveMQBytesMessage truncated = new ActiveMQBytesMessage();
        truncated.setContent(new ByteSequence(new byte[] {0, 0, 1}));
        truncated.setCompressed(true);
        assertRejected(truncated, null);
    }

    @Test
    public void testCompressedBodyInflatingPastLimitRejected() throws Exception {
        // a body that is all there but inflates to more than the allowed size
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(10000);
        out.write(new byte[10000]);
        final ActiveMQTextMessage message = compressed(new ActiveMQTextMessage(), bytes.toByteArray());

        // the inflated size is 10004 bytes
        MarshalledMessageValidator.validate(message, 10004);
        MessageFormatException e = assertThrows(MessageFormatException.class,
                () -> MarshalledMessageValidator.validate(message, 10003));
        assertTrue(e.getMessage(), e.getMessage().contains(
                "Inflated message body is larger than the allowed size: 10003"));

        final ActiveMQBytesMessage bytesMessage = compressedBytes(10000, new byte[10000]);
        MarshalledMessageValidator.validate(bytesMessage, 10000);
        e = assertThrows(MessageFormatException.class,
                () -> MarshalledMessageValidator.validate(bytesMessage, 9999));
        assertTrue(e.getMessage(), e.getMessage().contains(
                "Inflated message body is larger than the allowed size: 9999"));
    }

    @Test
    public void testCompressionBombRejected() throws Exception {
        // a stream message of zeros, NULL primitives, deflating to around 100 KB that
        // inflates to more than the default limit
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        DeflaterOutputStream deflater = new DeflaterOutputStream(compressed);
        byte[] zeros = new byte[64 * 1024];
        long size = MarshalledMessageValidator.DEFAULT_MAX_INFLATED_BODY_SIZE + zeros.length;
        for (long written = 0; written < size; written += zeros.length) {
            deflater.write(zeros);
        }
        deflater.close();
        assertTrue(compressed.size() < 1024 * 1024);

        ActiveMQStreamMessage message = new ActiveMQStreamMessage();
        message.setContent(new ByteSequence(compressed.toByteArray()));
        message.setCompressed(true);
        assertRejected(message, "Inflated message body is larger than the allowed size: "
                + MarshalledMessageValidator.DEFAULT_MAX_INFLATED_BODY_SIZE);

        // and a bytes message declaring more than the default limit
        assertRejected(compressedBytes((int) MarshalledMessageValidator.DEFAULT_MAX_INFLATED_BODY_SIZE + 1, new byte[10]),
                "Inflated message body is larger than the allowed size: "
                + MarshalledMessageValidator.DEFAULT_MAX_INFLATED_BODY_SIZE);
    }

    @Test
    public void testCorruptCompressedBodyRejected() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("text");

        // not a zlib stream
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setContent(new ByteSequence(bytes.toByteArray()));
        message.setCompressed(true);
        assertRejected(message, null);

        ActiveMQMapMessage map = new ActiveMQMapMessage();
        map.setContent(new ByteSequence(bytes.toByteArray()));
        map.setCompressed(true);
        assertRejected(map, null);

        ActiveMQBytesMessage bytesMessage = new ActiveMQBytesMessage();
        ByteArrayOutputStream invalid = new ByteArrayOutputStream();
        out = new DataOutputStream(invalid);
        out.writeInt(4);
        out.writeBytes("text");
        bytesMessage.setContent(new ByteSequence(invalid.toByteArray()));
        bytesMessage.setCompressed(true);
        assertRejected(bytesMessage, null);

        // a truncated zlib stream
        ActiveMQTextMessage text = new ActiveMQTextMessage();
        text.setText(repeat('x', 1000) + "Ω");
        text.compress();
        ByteSequence content = text.getContent();
        ActiveMQTextMessage truncated = new ActiveMQTextMessage();
        truncated.setContent(new ByteSequence(Arrays.copyOfRange(content.getData(), content.getOffset(),
                content.getOffset() + content.getLength() / 2)));
        truncated.setCompressed(true);
        assertRejected(truncated, null);
    }

    @Test
    public void testOtherBodiesNotInspected() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(Integer.MAX_VALUE);
        out.writeBytes("bytes");

        ActiveMQBytesMessage bytesMessage = new ActiveMQBytesMessage();
        bytesMessage.setContent(new ByteSequence(bytes.toByteArray()));
        MarshalledMessageValidator.validate(bytesMessage);

        ActiveMQMessage message = new ActiveMQMessage();
        message.setContent(new ByteSequence(bytes.toByteArray()));
        MarshalledMessageValidator.validate(message);
        assertArrayEquals(bytes.toByteArray(), message.getContent().getData());
    }

    private static void assertRejected(final Message message, String expectedError) {
        MessageFormatException e = assertThrows(MessageFormatException.class,
                () -> MarshalledMessageValidator.validate(message));
        if (expectedError != null) {
            assertTrue(e.getMessage(), e.getMessage().contains(expectedError));
        }
    }

    private static Message roundTrip(Message message) throws IOException {
        message.setDestination(new ActiveMQQueue("test.queue"));
        OpenWireFormat format = new OpenWireFormat();
        return (Message) format.unmarshal(format.marshal(message));
    }

    private static ActiveMQMessage propertiesMessage(byte[] properties) {
        ActiveMQMessage message = new ActiveMQMessage();
        message.setMarshalledProperties(new ByteSequence(properties));
        return message;
    }

    private static ActiveMQStreamMessage streamMessage(byte[] content) {
        ActiveMQStreamMessage message = new ActiveMQStreamMessage();
        message.setContent(new ByteSequence(content));
        return message;
    }

    // Sets the body to the deflated content the same way a map, text or stream message is compressed
    private static <T extends Message> T compressed(T message, byte[] content) throws IOException {
        message.setContent(new ByteSequence(deflate(content)));
        message.setCompressed(true);
        return message;
    }

    // A compressed bytes body, the declared length followed by the deflated content
    private static ActiveMQBytesMessage compressedBytes(int length, byte[] content) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(length);
        out.write(deflate(content));
        out.close();
        ActiveMQBytesMessage message = new ActiveMQBytesMessage();
        message.setContent(new ByteSequence(bytes.toByteArray()));
        message.setCompressed(true);
        return message;
    }

    private static byte[] deflate(byte[] content) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DeflaterOutputStream out = new DeflaterOutputStream(bytes);
        out.write(content);
        out.close();
        return bytes.toByteArray();
    }

    private static byte[] marshal(Map<String, Object> map) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        MarshallingSupport.marshalPrimitiveMap(map, out);
        out.close();
        return bytes.toByteArray();
    }

    // Starts a map with a single entry, the caller writes the value
    private static DataOutputStream mapWithSingleKey(ByteArrayOutputStream bytes) throws IOException {
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(1);
        out.writeUTF("key");
        return out;
    }

    // A properties map holding lists nested to the given depth
    private static byte[] nestedLists(int depth) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = mapWithSingleKey(bytes);
        for (int i = 0; i < depth; i++) {
            out.writeByte(MarshallingSupport.LIST_TYPE);
            out.writeInt(1);
        }
        out.writeByte(MarshallingSupport.NULL);
        return bytes.toByteArray();
    }

    // A properties map holding maps nested to the given depth
    private static byte[] nestedMaps(int depth) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = mapWithSingleKey(bytes);
        for (int i = 0; i < depth; i++) {
            out.writeByte(MarshallingSupport.MAP_TYPE);
            out.writeInt(1);
            out.writeUTF("k");
        }
        out.writeByte(MarshallingSupport.NULL);
        return bytes.toByteArray();
    }

    private static String repeat(char c, int count) {
        char[] chars = new char[count];
        Arrays.fill(chars, c);
        return new String(chars);
    }
}
