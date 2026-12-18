/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbitmq.client;

import java.time.Instant;

import org.junit.jupiter.api.Test;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * @author Seunghyeon An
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

}
