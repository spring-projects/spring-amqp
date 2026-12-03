/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbit.support;

import java.io.DataInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.LongString;
import com.rabbitmq.client.impl.LongStringHelper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Soeren Unruh
 * @author Gary Russell
 * @author Johan Kaving
 * @author Artem Bilan
 * @author WooSeung Kim
 *
 * @since 1.3
 */
public class DefaultMessagePropertiesConverterTests {

	private final DefaultMessagePropertiesConverter messagePropertiesConverter =
			new DefaultMessagePropertiesConverter();

	private final Envelope envelope = new Envelope(0, false, null, null);

	private final LongString longString = LongStringHelper.asLongString("longString");

	private String longStringString;

	@BeforeEach
	public void init() {
		longStringString = new String(longString.getBytes(), StandardCharsets.UTF_8);
	}

	@Test
	public void testToMessagePropertiesLongString() {
		Map<String, Object> headers = new HashMap<>();
		headers.put("longString", longString);
		BasicProperties source = new BasicProperties.Builder()
				.headers(headers)
				.build();
		MessageProperties messageProperties = messagePropertiesConverter.toMessageProperties(source, envelope, "UTF-8");
		assertThat(messageProperties.getHeaders()).containsEntry("longString", longStringString);
	}

	@Test
	public void testToMessagePropertiesLongStringInList() {
		Map<String, Object> headers = new HashMap<>();
		headers.put("list", Collections.singletonList(longString));
		BasicProperties source = new BasicProperties.Builder()
				.headers(headers)
				.build();
		MessageProperties messageProperties = messagePropertiesConverter.toMessageProperties(source, envelope, "UTF-8");
		assertThat(((List<?>) messageProperties.getHeaders().get("list")).get(0)).isEqualTo(longStringString);
	}

	@Test
	public void testToMessagePropertiesLongStringDeepInList() {
		Map<String, Object> headers = new HashMap<>();
		headers.put("list", List.of(Collections.singletonList(longString)));
		BasicProperties source = new BasicProperties.Builder()
				.headers(headers)
				.build();
		MessageProperties messageProperties = messagePropertiesConverter.toMessageProperties(source, envelope, "UTF-8");
		assertThat(((List<?>) ((List<?>) messageProperties.getHeaders().get("list")).get(0)).get(0))
				.isEqualTo(longStringString);
	}

	@Test
	@SuppressWarnings("unchecked")
	public void testToMessagePropertiesLongStringInMap() {
		Map<String, Object> mapWithLongString = new HashMap<>();
		mapWithLongString.put("longString", longString);
		Map<String, Object> headers = new HashMap<>();
		headers.put("map", mapWithLongString);
		BasicProperties source = new BasicProperties.Builder()
				.headers(headers)
				.build();
		MessageProperties messageProperties = messagePropertiesConverter.toMessageProperties(source, envelope, "UTF-8");
		assertThat(((Map<String, Object>) messageProperties.getHeaders().get("map")).get("longString"))
				.isEqualTo(longStringString);
	}

	@Test
	public void testToMessagePropertiesXDeathCount() {
		Map<String, Object> headers = new HashMap<>();

		headers.put("x-death", List.of(Map.of("count", 2)));

		BasicProperties source = new BasicProperties.Builder()
				.headers(headers)
				.build();

		MessageProperties messageProperties = messagePropertiesConverter.toMessageProperties(source, envelope, "UTF-8");

		assertThat(messageProperties.getRetryCount()).isEqualTo(2);
	}

	@Test
	public void testLongLongString() {
		Map<String, Object> headers = new HashMap<>();
		headers.put("longString", longString);
		headers.put("string1025", LongStringHelper.asLongString(new byte[1025]));
		byte[] longBytes = new byte[1026];
		longBytes[0] = 'a';
		longBytes[1025] = 'z';
		LongString longString1026 = LongStringHelper.asLongString(longBytes);
		headers.put("string1026", longString1026);
		BasicProperties source = new BasicProperties.Builder()
				.headers(headers)
				.build();
		MessagePropertiesConverter converter = new DefaultMessagePropertiesConverter(1024, true);
		MessageProperties messageProperties = converter.toMessageProperties(source, envelope, "UTF-8");
		assertThat(messageProperties.getHeaders().get("longString")).isInstanceOf(String.class);
		assertThat(messageProperties.getHeaders().get("string1025")).isInstanceOf(DataInputStream.class);
		assertThat(messageProperties.getHeaders().get("string1026")).isInstanceOf(DataInputStream.class);
		MessagePropertiesConverter longConverter = new DefaultMessagePropertiesConverter(1025, true);
		messageProperties = longConverter.toMessageProperties(source, envelope, "UTF-8");
		assertThat(messageProperties.getHeaders().get("longString")).isInstanceOf(String.class);
		assertThat(messageProperties.getHeaders().get("string1025")).isInstanceOf(String.class);
		assertThat(messageProperties.getHeaders().get("string1026")).isInstanceOf(DataInputStream.class);

		longConverter = new DefaultMessagePropertiesConverter(1025);
		messageProperties = longConverter.toMessageProperties(source, envelope, "UTF-8");
		assertThat(messageProperties.getHeaders().get("longString")).isInstanceOf(String.class);
		assertThat(messageProperties.getHeaders().get("string1025")).isInstanceOf(String.class);
		assertThat(messageProperties.getHeaders().get("string1026")).isInstanceOf(LongString.class);

		BasicProperties basicProperties = longConverter.fromMessageProperties(messageProperties, "UTF-8");
		assertThat(basicProperties.getHeaders().get("string1026").toString()).isEqualTo(longString1026.toString());
	}

	@Test
	public void testFromUnsupportedValue() {
		MessageProperties messageProperties = new MessageProperties();
		messageProperties.setHeader("unsupported", new Object());
		BasicProperties basicProps = messagePropertiesConverter.fromMessageProperties(messageProperties, "UTF-8");
		assertThat(basicProps.getHeaders().get("unsupported")).isInstanceOf(String.class);
	}

	@Test
	public void testFromUnsupportedValueInList() {
		MessageProperties messageProperties = new MessageProperties();
		List<Object> listWithUnsupportedValue = List.of(new Object());
		messageProperties.setHeader("list", listWithUnsupportedValue);
		BasicProperties basicProps = messagePropertiesConverter.fromMessageProperties(messageProperties, "UTF-8");
		assertThat(((List<?>) basicProps.getHeaders().get("list")).get(0) instanceof String).isTrue();
	}

	@Test
	@SuppressWarnings("unchecked")
	public void testFromUnsupportedValueDeepInList() {
		MessageProperties messageProperties = new MessageProperties();
		List<List<Object>> listWithUnsupportedValue = List.of(List.of(new Object()));
		messageProperties.setHeader("list", listWithUnsupportedValue);
		BasicProperties basicProps = messagePropertiesConverter.fromMessageProperties(messageProperties, "UTF-8");
		assertThat(((List<Object>) ((List<?>) basicProps.getHeaders().get("list")).get(0)).get(0))
				.isInstanceOf(String.class);
	}

	@Test
	@SuppressWarnings("unchecked")
	public void testFromUnsupportedValueInMap() {
		MessageProperties messageProperties = new MessageProperties();
		Map<String, Object> mapWithUnsupportedValue = new HashMap<String, Object>();
		mapWithUnsupportedValue.put("unsupported", new Object());
		messageProperties.setHeader("map", mapWithUnsupportedValue);
		BasicProperties basicProps = messagePropertiesConverter.fromMessageProperties(messageProperties, "UTF-8");
		assertThat(((Map<String, Object>) basicProps.getHeaders().get("map")).get("unsupported"))
				.isInstanceOf(String.class);
	}

	@Test
	public void testInboundDeliveryMode() {
		DefaultMessagePropertiesConverter converter = new DefaultMessagePropertiesConverter();
		MessageProperties props = new MessageProperties();
		String[] strings = new String[] {"1", "2"};
		props.getHeaders().put("strings", strings);
		props.getHeaders().put("objects", new Object[] {new Foo()});
		props.setDeliveryMode(MessageDeliveryMode.NON_PERSISTENT);
		BasicProperties bProps = converter.fromMessageProperties(props, "UTF-8");
		assertThat(bProps.getDeliveryMode().intValue())
				.isEqualTo(MessageDeliveryMode.toInt(MessageDeliveryMode.NON_PERSISTENT));
		props = converter.toMessageProperties(bProps, null, "UTF-8");
		assertThat(props.getReceivedDeliveryMode()).isEqualTo(MessageDeliveryMode.NON_PERSISTENT);
		assertThat((Object[]) props.getHeaders().get("strings")).isEqualTo(strings);
		assertThat(Arrays.asList((Object[]) props.getHeaders().get("objects")).toString()).isEqualTo("[FooAsAString]");
		assertThat(props.getDeliveryMode()).isNull();
	}

	@Test
	public void inboundDeliveryModeOutsideOneOrTwoIsIgnored() {
		BasicProperties zero = new BasicProperties.Builder()
				.deliveryMode(0)
				.contentType("text/plain")
				.build();
		MessageProperties converted = this.messagePropertiesConverter.toMessageProperties(zero, this.envelope, "UTF-8");
		assertThat(converted.getReceivedDeliveryMode()).isNull();
		assertThat(converted.getDeliveryMode()).isNull();
		assertThat(converted.getContentType()).isEqualTo("text/plain");

		BasicProperties three = new BasicProperties.Builder().deliveryMode(3).build();
		converted = this.messagePropertiesConverter.toMessageProperties(three, this.envelope, "UTF-8");
		assertThat(converted.getReceivedDeliveryMode()).isNull();

		BasicProperties other = new BasicProperties.Builder().deliveryMode(255).build();
		converted = this.messagePropertiesConverter.toMessageProperties(other, this.envelope, "UTF-8");
		assertThat(converted.getReceivedDeliveryMode()).isNull();

		BasicProperties persistent = new BasicProperties.Builder().deliveryMode(2).build();
		converted = this.messagePropertiesConverter.toMessageProperties(persistent, this.envelope, "UTF-8");
		assertThat(converted.getReceivedDeliveryMode()).isEqualTo(MessageDeliveryMode.PERSISTENT);
		assertThat(converted.getDeliveryMode()).isNull();

		BasicProperties nonPersistent = new BasicProperties.Builder().deliveryMode(1).build();
		converted = this.messagePropertiesConverter.toMessageProperties(nonPersistent, this.envelope, "UTF-8");
		assertThat(converted.getReceivedDeliveryMode()).isEqualTo(MessageDeliveryMode.NON_PERSISTENT);

		BasicProperties absent = new BasicProperties.Builder().contentType("text/plain").build();
		converted = this.messagePropertiesConverter.toMessageProperties(absent, this.envelope, "UTF-8");
		assertThat(converted.getReceivedDeliveryMode()).isNull();
		assertThat(converted.getContentType()).isEqualTo("text/plain");
	}

	@Test
	public void testClassHeader() {
		MessageProperties props = new MessageProperties();
		props.setHeader("aClass", getClass());
		BasicProperties basic = new DefaultMessagePropertiesConverter().fromMessageProperties(props, "UTF8");
		assertThat(basic.getHeaders().get("aClass")).isEqualTo(getClass().getName());
	}

	@Test
	public void testRetryCount() {
		MessageProperties props = new MessageProperties();
		props.incrementRetryCount();
		BasicProperties basic = new DefaultMessagePropertiesConverter().fromMessageProperties(props, "UTF8");
		assertThat(basic.getHeaders().get(MessageProperties.RETRY_COUNT)).isEqualTo(1L);
		props.incrementRetryCount();
		basic = new DefaultMessagePropertiesConverter().fromMessageProperties(props, "UTF8");
		assertThat(basic.getHeaders().get(MessageProperties.RETRY_COUNT)).isEqualTo(2L);
	}

	@Test
	public void forgedXDeath() {
		Map<String, Object> headers = new HashMap<>();

		headers.put("x-death", List.of("count"));

		BasicProperties source = new BasicProperties.Builder()
				.headers(headers)
				.build();

		MessageProperties messageProperties = messagePropertiesConverter.toMessageProperties(source, envelope, "UTF-8");
		assertThat(messageProperties.getXDeathHeader()).isNull();
		assertThat(messageProperties.getHeaders()).doesNotContainKey(MessageProperties.X_DEATH);
	}

	@Test
	public void tooDeeplyNestedHeaderIsIgnored() {
		Object tooDeep = new ArrayList<>();
		for (int i = 0; i < 10_000; i++) {
			tooDeep = List.of(tooDeep);
		}
		Object allowed = LongStringHelper.asLongString("allowed");
		for (int i = 0; i < 16; i++) {
			allowed = List.of(Map.of("nested", allowed));
		}

		Map<String, Object> headers = new HashMap<>();
		headers.put("tooDeep", tooDeep);
		headers.put("x-death", tooDeep);
		headers.put("allowed", allowed);
		headers.put("simple", "value");

		BasicProperties source = new BasicProperties.Builder()
				.headers(headers)
				.build();

		MessageProperties messageProperties = messagePropertiesConverter.toMessageProperties(source, envelope, "UTF-8");
		assertThat(messageProperties.getHeaders())
				.doesNotContainKeys("tooDeep", MessageProperties.X_DEATH)
				.containsEntry("simple", "value")
				.containsKey("allowed");

		Object converted = messageProperties.getHeader("allowed");
		for (int i = 0; i < 16; i++) {
			converted = ((Map<?, ?>) ((List<?>) converted).get(0)).get("nested");
		}
		assertThat(converted).isEqualTo("allowed");
	}

	private static class Foo {

		Foo() {
		}

		@Override
		public String toString() {
			return "FooAsAString";
		}

	}

}
