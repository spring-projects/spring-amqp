/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbitmq.client.listener;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.client.amqp.ConsumerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageListener;
import org.springframework.amqp.listener.FatalListenerExecutionException;
import org.springframework.amqp.listener.ListenerExecutionFailedException;
import org.springframework.amqp.rabbitmq.client.AmqpConnectionFactory;
import org.springframework.amqp.support.converter.MessageConversionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * @author Artem Bilan
 * @author Yingzi Zhang
 *
 * @since 4.0.7
 */
class RabbitAmqpListenerContainerErrorTests {

	private final AmqpConnectionFactory connectionFactory = mock();

	private final RabbitAmqpListenerContainer container = new RabbitAmqpListenerContainer(this.connectionFactory);

	private final MessageListener listener = mock();

	private final ConsumerBuilder consumerBuilder = mock(RETURNS_SELF);

	private final Consumer consumer = mock();

	@BeforeEach
	void setUp() {
		Connection connection = mock();
		given(this.connectionFactory.getConnection()).willReturn(connection);
		given(connection.consumerBuilder()).willReturn(this.consumerBuilder);
		given(this.consumerBuilder.build()).willReturn(this.consumer);
		this.container.setQueueNames("conversion-errors");
		this.container.setupMessageListener(this.listener);
		this.container.afterPropertiesSet();
		this.container.start();
	}

	@AfterEach
	void tearDown() {
		this.container.stop();
		this.container.destroy();
	}

	@Test
	void swallowedConversionFailureIsDiscardedWithoutStoppingContainer() {
		this.container.setErrorHandler(exception -> {
		});

		verifyConversionFailureIsDiscarded();
	}

	@Test
	void rethrownConversionFailureIsDiscardedWithoutStoppingContainer() {
		this.container.setErrorHandler(exception -> {
			throw (RuntimeException) exception;
		});

		verifyConversionFailureIsDiscarded();
	}

	private void verifyConversionFailureIsDiscarded() {
		Message message = new Message(new byte[] {'{'});
		ListenerExecutionFailedException exception = new ListenerExecutionFailedException(
				"Cannot convert message", new MessageConversionException("Malformed JSON"), message);
		willThrow(exception).willDoNothing().given(this.listener).onMessage(any());
		Consumer.Context failedContext = mock();
		Consumer.MessageHandler handler = messageHandler();

		handler.handle(failedContext, nativeMessage());

		verify(failedContext).discard();
		verify(failedContext, never()).requeue();
		verify(failedContext, never()).accept();
		assertThat(this.container.isRunning()).isTrue();

		Consumer.Context nextContext = mock();
		handler.handle(nextContext, nativeMessage());

		verify(nextContext).accept();
		verify(nextContext, never()).discard();
		verify(nextContext, never()).requeue();
		verify(this.listener, times(2)).onMessage(any());
		assertThat(this.container.isRunning()).isTrue();
	}

	@Test
	void explicitFatalListenerFailureStillStopsContainerAndRequeues() {
		this.container.setErrorHandler(exception -> {
		});
		FatalListenerExecutionException exception = new FatalListenerExecutionException("Listener cannot continue");
		willThrow(exception).given(this.listener).onMessage(any());
		Consumer.Context context = mock();

		messageHandler().handle(context, nativeMessage());

		assertThat(this.container.isRunning()).isFalse();
		verify(context).requeue();
		verify(context, never()).discard();
		verify(context, never()).accept();
	}

	@Test
	void consumerWithUnsettledMessagesIsClosedWhenGracefulShutdownPeriodIsOver() throws InterruptedException {
		given(this.consumer.unsettledMessageCount()).willReturn(1L);
		this.container.setGracefulShutdownPeriod(Duration.ofMillis(100));
		CountDownLatch stopped = new CountDownLatch(1);

		this.container.stop(stopped::countDown);

		assertThat(stopped.await(10, TimeUnit.SECONDS)).isTrue();
		verify(this.consumer, timeout(10_000)).close();
	}

	private Consumer.MessageHandler messageHandler() {
		ArgumentCaptor<Consumer.MessageHandler> captor = ArgumentCaptor.captor();
		verify(this.consumerBuilder).messageHandler(captor.capture());
		return captor.getValue();
	}

	private static com.rabbitmq.client.amqp.Message nativeMessage() {
		com.rabbitmq.client.amqp.Message message = mock();
		given(message.body()).willReturn(new byte[] {'{'});
		given(message.ttl()).willReturn(Duration.ZERO);
		return message;
	}

}
