/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbitmq.client;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import com.rabbitmq.client.amqp.AmqpException;
import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.client.amqp.ConsumerBuilder;
import com.rabbitmq.client.amqp.Publisher;
import com.rabbitmq.client.amqp.PublisherBuilder;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.ReceiveAndReplyMessageCallback;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.withSettings;

/**
 * @author Sharang Gupta
 * @author Yingzi Zhang
 *
 * @since 4.0.7
 */
public class RabbitAmqpTemplateUnitTests {

	private final Connection connection = mock();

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

	@Test
	void receiveAndReplyHandlesOnlyOneRequest() {
		AmqpConnectionFactory connectionFactory = mock();
		given(connectionFactory.getConnection()).willReturn(this.connection);
		ConsumerBuilder consumerBuilder = mock(ConsumerBuilder.class, RETURNS_SELF);
		Consumer consumer = mock();
		given(this.connection.consumerBuilder()).willReturn(consumerBuilder);
		given(consumerBuilder.build()).willReturn(consumer);
		PublisherBuilder publisherBuilder = mock(PublisherBuilder.class, RETURNS_SELF);
		Publisher publisher = mock();
		given(this.connection.publisherBuilder()).willReturn(publisherBuilder);
		given(publisherBuilder.build()).willReturn(publisher);
		given(publisher.message()).willReturn(mock(com.rabbitmq.client.amqp.Message.class, RETURNS_DEEP_STUBS));
		RabbitAmqpTemplate template = new RabbitAmqpTemplate(connectionFactory);
		AtomicInteger handledRequests = new AtomicInteger();
		ReceiveAndReplyMessageCallback callback =
				(request) -> {
					handledRequests.incrementAndGet();
					return request;
				};

		CompletableFuture<Boolean> result = template.receiveAndReply("test.queue", callback);

		ArgumentCaptor<Consumer.MessageHandler> messageHandler = ArgumentCaptor.forClass(Consumer.MessageHandler.class);
		verify(consumerBuilder).messageHandler(messageHandler.capture());
		Consumer.Context firstContext = mock();
		Consumer.Context secondContext = mock();
		// The consumer may deliver the next message before it is closed
		messageHandler.getValue().handle(firstContext, request("first"));
		messageHandler.getValue().handle(secondContext, request("second"));

		assertThat(result).isCompletedWithValue(true);
		assertThat(handledRequests).hasValue(1);
		verify(firstContext).accept();
		verifyNoInteractions(secondContext);
	}

	private static com.rabbitmq.client.amqp.Message request(String messageId) {
		com.rabbitmq.client.amqp.Message request = mock();
		given(request.messageId()).willReturn(messageId);
		given(request.replyTo()).willReturn("test.replies");
		given(request.ttl()).willReturn(Duration.ZERO);
		given(request.body()).willReturn("data".getBytes());
		return request;
	}

}
