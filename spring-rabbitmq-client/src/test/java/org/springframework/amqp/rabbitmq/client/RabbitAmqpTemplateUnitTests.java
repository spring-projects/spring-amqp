/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbitmq.client;

import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.function.BiConsumer;

import com.rabbitmq.client.amqp.AmqpException;
import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Publisher;
import com.rabbitmq.client.amqp.PublisherBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.withSettings;

/**
 * @author Sharang Gupta
 *
 * @since 4.0.7
 */
public class RabbitAmqpTemplateUnitTests {

	private final Connection connection = mock();

	@Test
	void deliveryTimeIsWrittenAsAnAnnotation() {
		Instant deliveryTime = Instant.ofEpochMilli(1_800_000_000_000L);
		Message message = new Message(new byte[0]);
		message.getMessageProperties().setDeliveryTime(deliveryTime);
		message.getMessageProperties().setHeader("order-id", "order-42");
		com.rabbitmq.client.amqp.Message amqpMessage = mock(com.rabbitmq.client.amqp.Message.class, RETURNS_SELF);

		RabbitAmqpUtils.toAmqpMessage(message, amqpMessage);

		verify(amqpMessage).annotation(MessageProperties.DELIVERY_TIME, deliveryTime.toEpochMilli());
		verify(amqpMessage).property("order-id", "order-42");
		verify(amqpMessage, never()).property(eq(MessageProperties.DELIVERY_TIME), anyLong());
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

		Message message = RabbitAmqpUtils.fromAmqpMessage(amqpMessage, null);

		assertThat(message.getMessageProperties().getDeliveryTimeEpochMillis()).isEqualTo(deliveryTime);
	}

	@Test
	void temporaryPublisherIsClosedWhenPublishFails() {
		AmqpConnectionFactory connectionFactory =
				mock(AmqpConnectionFactory.class, withSettings().extraInterfaces(RoutingAmqpConnectionFactory.class));
		given(connectionFactory.getConnection()).willReturn(this.connection);
		PublisherBuilder publisherBuilder = mock(PublisherBuilder.class, RETURNS_SELF);
		Publisher publisher = mock();
		given(this.connection.publisherBuilder()).willReturn(publisherBuilder);
		given(publisherBuilder.build()).willReturn(publisher);
		given(publisher.message()).willReturn(mock(com.rabbitmq.client.amqp.Message.class, RETURNS_DEEP_STUBS));
		willThrow(new AmqpException("The publisher is closed")).given(publisher).publish(any(), any());
		RabbitAmqpTemplate template = new RabbitAmqpTemplate(connectionFactory);

		assertThatExceptionOfType(AmqpException.class)
				.isThrownBy(() -> template.send("test.queue", new Message("data".getBytes())));

		verify(publisher).close();
	}

}
