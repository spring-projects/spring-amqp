/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.client.listener;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.qpid.protonj2.client.Connection;
import org.apache.qpid.protonj2.client.Delivery;
import org.apache.qpid.protonj2.client.DeliveryState;
import org.apache.qpid.protonj2.client.Message;
import org.apache.qpid.protonj2.client.Receiver;
import org.apache.qpid.protonj2.client.futures.ClientFuture;
import org.apache.qpid.protonj2.client.impl.ClientReceiver;
import org.apache.qpid.protonj2.engine.impl.ProtonReceiver;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Answers;

import org.springframework.amqp.AmqpException;
import org.springframework.amqp.client.AmqpConnectionFactory;
import org.springframework.amqp.client.ProtonUtils;
import org.springframework.amqp.core.AmqpAcknowledgment;
import org.springframework.amqp.core.MessageListener;
import org.springframework.amqp.listener.adapter.HandlerAdapter;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.messaging.handler.annotation.support.DefaultMessageHandlerMethodFactory;
import org.springframework.messaging.handler.invocation.InvocableHandlerMethod;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Regression tests for unsupported message bodies terminating a consumer.
 *
 * @author Artem Bilan
 *
 * @since 4.1.3
 */
class AmqpMessageListenerContainerConversionTests {

	@ParameterizedTest
	@CsvSource({"true, false, false, NONE", "false, false, false, NONE",
			"true, true, false, NONE", "false, true, false, NONE",
			"true, false, true, NONE", "false, false, true, NONE",
			"true, true, true, NONE", "false, true, true, NONE",
			"true, false, false, RETHROW", "false, false, false, RETHROW",
			"true, false, true, RETHROW", "false, false, true, RETHROW"})
	void unsupportedBodyDoesNotStopConsumer(boolean autoAccept, boolean sequence, boolean adapter, String errorHandler)
			throws Exception {

		ConsumerHarness harness =
				new ConsumerHarness(autoAccept, errorHandler,
						Message.create(sequence ? List.of("unsupported") : "unsupported"),
						Message.create("valid".getBytes()));

		MessageListener listener =
				message -> {
					assertThat(message.getBody()).isEqualTo("valid".getBytes());
					harness.received.set(message);
					harness.stop();
				};

		if (adapter) {
			harness.run(new AmqpMessagingListenerAdapter(mock()) {

				@Override
				public void onDelivery(Delivery delivery, @Nullable AmqpAcknowledgment acknowledgment) throws Exception {
					if (delivery == harness.validDelivery) {
						listener.onMessage(ProtonUtils.fromProtonMessage(delivery.message()));
					}
					else {
						super.onDelivery(delivery, acknowledgment);
					}
				}

			});
		}
		else {
			harness.run(listener);
		}

		harness.verifyConversionFailureHandled(autoAccept, errorHandler);
	}

	@ParameterizedTest
	@CsvSource({"true, NONE", "false, NONE", "true, RETURN", "false, RETURN", "true, RETHROW", "false, RETHROW"})
	void malformedJsonDoesNotStopConsumer(boolean autoAccept, String errorHandler) throws Exception {
		ConsumerHarness harness = new ConsumerHarness(autoAccept, errorHandler,
				Message.create("{".getBytes()).contentType("application/json"),
				Message.create("{\"status\":\"valid\"}".getBytes())
						.contentType("application/json"));
		DefaultMessageHandlerMethodFactory factory = new DefaultMessageHandlerMethodFactory();
		factory.afterPropertiesSet();
		InvocableHandlerMethod invocableHandlerMethod =
				factory.createInvocableHandlerMethod(harness, ConsumerHarness.class.getMethod("handle", Map.class));
		HandlerAdapter handler = new HandlerAdapter(invocableHandlerMethod);
		AmqpMessagingListenerAdapter adapter = new AmqpMessagingListenerAdapter(handler);
		adapter.setMessageConverter(new JacksonJsonMessageConverter());

		harness.run(adapter);

		assertThat(harness.received.get())
				.isEqualTo(Map.of("status", "valid"));
		harness.verifyConversionFailureHandled(autoAccept, errorHandler);
	}

	@ParameterizedTest
	@CsvSource({"NONE", "RETHROW"})
	void nonConversionFailureRetainsExistingErrorHandling(String errorHandler) throws Exception {
		ConsumerHarness harness =
				new ConsumerHarness(true, errorHandler,
						Message.create("invalid".getBytes()),
						Message.create("valid".getBytes()));
		Class<? extends RuntimeException> expected =
				"NONE".equals(errorHandler)
						? AmqpException.class
						: IllegalStateException.class;

		assertThatExceptionOfType(expected)
				.isThrownBy(() -> harness.run(message -> {
					throw new IllegalArgumentException("Listener failure");
				}));

		assertThat(harness.received).hasNullValue();
	}

	private static class ConsumerHarness {

		final AmqpMessageListenerContainer container;

		final ClientReceiver receiver;

		final Delivery invalidDelivery = mock();

		final Delivery validDelivery = mock();

		final AtomicReference<Runnable> task = new AtomicReference<>();

		final AtomicReference<Object> received = new AtomicReference<>();

		final AtomicInteger errors = new AtomicInteger();

		ConsumerHarness(boolean autoAccept, String errorHandler, Message<?> invalidMessage, Message<?> validMessage)
				throws Exception {

			ProtonReceiver protonReceiver = mock();
			this.receiver = mock(invocation ->
					"protonLink".equals(invocation.getMethod().getName())
							? protonReceiver
							: Answers.RETURNS_DEFAULTS.answer(invocation));
			ClientFuture<Receiver> openFuture = mock();
			given(openFuture.get(anyLong(), any())).willReturn(this.receiver);
			willReturn(openFuture).given(this.receiver).openFuture();
			given(this.receiver.addCredit(100)).willReturn(this.receiver);
			Connection connection = mock();
			given(connection.openReceiver(eq("conversion_queue"), any())).willReturn(this.receiver);
			AmqpConnectionFactory connectionFactory = mock();
			given(connectionFactory.getConnection()).willReturn(connection);
			this.container = new AmqpMessageListenerContainer(connectionFactory);
			this.container.setAutoAccept(autoAccept);
			this.container.setQueueNames("conversion_queue");
			this.container.setTaskExecutor(this.task::set);
			if (!"NONE".equals(errorHandler)) {
				this.container.setErrorHandler(exception -> {
					this.errors.incrementAndGet();
					if ("RETHROW".equals(errorHandler)) {
						throw new IllegalStateException("Error handler failure", exception);
					}
				});
			}
			willReturn(invalidMessage).given(this.invalidDelivery).message();
			willReturn(validMessage).given(this.validDelivery).message();
			given(this.receiver.receive(anyLong(), any()))
					.willReturn(this.invalidDelivery, this.validDelivery);
		}

		void run(MessageListener listener) {
			this.container.setupMessageListener(listener);
			this.container.afterPropertiesSet();
			this.container.start();
			this.task.get().run();
		}

		public void handle(Map<String, Object> payload) {
			this.received.set(payload);
			stop();
		}

		void stop() {
			assertThatCode(((AutoCloseable) this.task.get())::close).doesNotThrowAnyException();
		}

		void verifyConversionFailureHandled(boolean autoAccept, String errorHandler) throws Exception {
			assertThat(this.received).doesNotHaveNullValue();
			assertThat(this.errors).hasValue("NONE".equals(errorHandler) ? 0 : 1);
			verify(this.invalidDelivery, never()).release();
			verify(this.receiver, times(2)).addCredit(100);
			if (!autoAccept) {
				verify(this.invalidDelivery)
						.disposition(argThat(state -> state.getType() == DeliveryState.Type.REJECTED), eq(true));
			}
		}

	}

}
