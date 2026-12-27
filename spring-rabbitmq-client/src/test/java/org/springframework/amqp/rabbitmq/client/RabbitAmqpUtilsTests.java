/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbitmq.client;

import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.function.BiConsumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * @author Seunghyeon An
 * @author Yingzi Zhang
 *
 * @since 4.2.2
 */
public class RabbitAmqpUtilsTests {

	@Test
	void deliveryTimeIsMappedToMessageAnnotation() {
		Instant deliveryTime = Instant.ofEpochMilli(1_800_000_000_123L);
		MessageProperties messageProperties = new MessageProperties();
		messageProperties.setDeliveryTime(deliveryTime);
		messageProperties.setHeader("customHeader", "customValue");
		com.rabbitmq.client.amqp.Message amqpMessage = mock(com.rabbitmq.client.amqp.Message.class, RETURNS_SELF);

		RabbitAmqpUtils.toAmqpMessage(new Message("payload".getBytes(), messageProperties), amqpMessage);

		verify(amqpMessage).annotation(MessageProperties.DELIVERY_TIME, deliveryTime.toEpochMilli());
		verify(amqpMessage, never()).property(eq(MessageProperties.DELIVERY_TIME), anyLong());
		verify(amqpMessage).property("customHeader", "customValue");
	}

	@Test
	void deliveryTimeAnnotationIsNotSetWhenDeliveryTimeIsCleared() {
		MessageProperties messageProperties = new MessageProperties();
		messageProperties.setDeliveryTime(1_800_000_000_123L);
		messageProperties.setDeliveryTime(null);
		com.rabbitmq.client.amqp.Message amqpMessage = mock(com.rabbitmq.client.amqp.Message.class, RETURNS_SELF);

		RabbitAmqpUtils.toAmqpMessage(new Message("payload".getBytes(), messageProperties), amqpMessage);

		verify(amqpMessage, never()).annotation(eq(MessageProperties.DELIVERY_TIME), any());
	}

	@Test
	void unsupportedHeaderValuesAreMappedToStrings() {
		Instant instant = Instant.ofEpochMilli(1_800_000_000_123L);
		MessageProperties messageProperties = new MessageProperties();
		messageProperties.setHeader("instantHeader", instant);
		messageProperties.setHeader("enumHeader", MessageDeliveryMode.PERSISTENT);
		messageProperties.setHeader("classHeader", String.class);
		com.rabbitmq.client.amqp.Message amqpMessage = mock(com.rabbitmq.client.amqp.Message.class, RETURNS_SELF);

		RabbitAmqpUtils.toAmqpMessage(new Message("payload".getBytes(), messageProperties), amqpMessage);

		verify(amqpMessage).property("instantHeader", instant.toString());
		verify(amqpMessage).property("enumHeader", "PERSISTENT");
		verify(amqpMessage).property("classHeader", "java.lang.String");
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	void deliveryTimeAnnotationTakesPrecedenceOverApplicationProperty(boolean timestamp) {
		long deliveryTime = 1_800_000_000_000L;
		com.rabbitmq.client.amqp.Message amqpMessage = mock();
		given(amqpMessage.body()).willReturn(new byte[0]);
		given(amqpMessage.ttl()).willReturn(Duration.ofMillis(0xFFFF_FFFFL));
		given(amqpMessage.annotation(MessageProperties.DELIVERY_TIME))
				.willReturn(timestamp ? new Date(deliveryTime) : deliveryTime);
		given(amqpMessage.forEachProperty(any())).willAnswer((invocation) -> {
			BiConsumer<String, Object> consumer = invocation.getArgument(0);
			consumer.accept(MessageProperties.DELIVERY_TIME, 1_700_000_000_000L);
			return amqpMessage;
		});

		Message message = RabbitAmqpUtils.fromAmqpMessage(amqpMessage, null, null);

		assertThat(message.getMessageProperties().getDeliveryTimeEpochMillis()).isEqualTo(deliveryTime);
	}

}
