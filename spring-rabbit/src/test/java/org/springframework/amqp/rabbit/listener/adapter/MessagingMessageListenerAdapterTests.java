/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbit.listener.adapter;

import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.tck.TestObservationRegistry;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.handler.DefaultTracingObservationHandler;
import io.micrometer.tracing.handler.PropagatingReceiverTracingObservationHandler;
import io.micrometer.tracing.handler.PropagatingSenderTracingObservationHandler;
import io.micrometer.tracing.propagation.Propagator;
import io.micrometer.tracing.test.simple.SimpleSpan;
import io.micrometer.tracing.test.simple.SimpleTracer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import reactor.core.publisher.Mono;

import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.listener.ListenerExecutionFailedException;
import org.springframework.amqp.listener.adapter.DelegatingInvocableHandler;
import org.springframework.amqp.listener.adapter.HandlerAdapter;
import org.springframework.amqp.listener.adapter.ReplyFailureException;
import org.springframework.amqp.rabbit.listener.api.RabbitListenerErrorHandler;
import org.springframework.amqp.rabbit.support.micrometer.RabbitListenerObservation;
import org.springframework.amqp.rabbit.support.micrometer.RabbitMessageReceiverContext;
import org.springframework.amqp.rabbit.test.MessageTestUtils;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.amqp.support.AmqpMessageHeaderAccessor;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.amqp.support.converter.SimpleMessageConverter;
import org.springframework.amqp.utils.test.TestUtils;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.messaging.Message;
import org.springframework.messaging.handler.annotation.Headers;
import org.springframework.messaging.handler.annotation.support.DefaultMessageHandlerMethodFactory;
import org.springframework.messaging.handler.invocation.InvocableHandlerMethod;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.messaging.support.MessageHeaderAccessor;
import org.springframework.util.ReflectionUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/**
 * @author Stephane Nicoll
 * @author Artem Bilan
 * @author Gary Russell
 * @author Kai Stapel
 * @author Aram Peres
 * @author Arnab Nandy
 * @author Ngoc Nhan
 * @author WooSeung Kim
 */
public class MessagingMessageListenerAdapterTests {

	private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";

	private static final String SPAN_ID = "00f067aa0ba902b7";

	private final DefaultMessageHandlerMethodFactory factory = new DefaultMessageHandlerMethodFactory();

	private final SampleBean sample = new SampleBean();

	@BeforeEach
	public void setup() {
		initializeFactory(factory);
	}

	@Test
	public void buildMessageWithStandardMessage() {
		Message<String> result = MessageBuilder.withPayload("Response")
				.setHeader("foo", "bar")
				.setHeader(AmqpHeaders.TYPE, "msg_type")
				.setHeader(AmqpHeaders.REPLY_TO, "reply")
				.build();

		Channel session = mock(Channel.class);
		MessagingMessageListenerAdapter listener = getSimpleInstance("echo", Message.class);
		org.springframework.amqp.core.Message replyMessage = listener.buildMessage(session, result, null);

		assertThat(replyMessage).as("reply should never be null").isNotNull();
		assertThat(new String(replyMessage.getBody())).isEqualTo("Response");
		assertThat(replyMessage.getMessageProperties().getType()).as("type header not copied").isEqualTo("msg_type");
		assertThat(replyMessage.getMessageProperties().getReplyTo()).as("replyTo header not copied").isEqualTo("reply");
		assertThat(replyMessage.getMessageProperties().getHeaders().get("foo")).as("custom header not copied").isEqualTo("bar");
	}

	@Test
	public void exceptionInListener() {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("foo");
		Channel channel = mock(Channel.class);
		MessagingMessageListenerAdapter listener = getSimpleInstance("fail", String.class);

		assertThatExceptionOfType(ListenerExecutionFailedException.class)
				.isThrownBy(() -> listener.onMessage(message, channel))
				.withCauseExactlyInstanceOf(IllegalArgumentException.class)
				.havingCause()
				.withMessage("Expected test exception");
	}

	@Test
	public void exceptionInListenerBadReturnExceptionSetting() {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("foo");
		Channel channel = mock(Channel.class);
		MessagingMessageListenerAdapter listener = getSimpleInstance("fail", true, String.class);
		assertThatExceptionOfType(ListenerExecutionFailedException.class)
				.isThrownBy(() -> listener.onMessage(message, channel))
				.withCauseExactlyInstanceOf(IllegalArgumentException.class)
				.havingCause()
				.withMessage("Expected test exception");
	}

	@Test
	public void exceptionInMultiListenerReturnException() throws Exception {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("foo");
		Channel channel = mock(Channel.class);
		MessagingMessageListenerAdapter listener = getMultiInstance("fail", "failWithReturn", true, String.class,
				Integer.class);
		assertThatExceptionOfType(ListenerExecutionFailedException.class)
				.isThrownBy(() -> listener.onMessage(message, channel))
				.withCauseExactlyInstanceOf(IllegalArgumentException.class)
				.havingCause()
				.withMessage("Expected test exception");
		final org.springframework.amqp.core.Message replyMsg = new SimpleMessageConverter().toMessage(42, new MessageProperties());
		assertThatExceptionOfType(ReplyFailureException.class)
				.isThrownBy(() -> listener.onMessage(replyMsg, channel))
				.withMessageContaining("Failed to send reply");
		message.getMessageProperties().setReplyTo("foo/bar");
		listener.onMessage(message, channel);
		verify(channel).basicPublish(eq("foo"), eq("bar"), eq(false), any(BasicProperties.class), any(byte[].class));
	}

	@Test
	public void exceptionInInvocation() {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("foo");
		Channel channel = mock(Channel.class);
		MessagingMessageListenerAdapter listener = getSimpleInstance("wrongParam", Integer.class);

		assertThatExceptionOfType(ListenerExecutionFailedException.class)
				.isThrownBy(() -> listener.onMessage(message, channel))
				.withCauseExactlyInstanceOf(org.springframework.messaging.converter.MessageConversionException.class);
	}

	@Test
	public void genericMessageTest1() throws Exception {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("\"foo\"");
		Channel channel = mock(Channel.class);
		MessagingMessageListenerAdapter listener = getSimpleInstance("withGenericMessageAnyType", Message.class);
		listener.setMessageConverter(new JacksonJsonMessageConverter());
		message.getMessageProperties().setContentType("application/json");
		listener.onMessage(message, channel);
		assertThat(this.sample.payload.getClass()).isEqualTo(String.class);
		message = org.springframework.amqp.core.MessageBuilder
				.withBody("{ \"foo\" : \"bar\" }".getBytes())
				.andProperties(message.getMessageProperties())
				.build();
		listener.onMessage(message, channel);
		assertThat(this.sample.payload.getClass()).isEqualTo(LinkedHashMap.class);
	}

	@Test
	void headers() throws Exception {
		MessagingMessageListenerAdapter listener = getSimpleInstance("withHeaders", Foo.class, Map.class);
		assertThat(TestUtils.<Type>getPropertyValue(listener, "messagingMessageConverter.inferredArgumentType"))
				.isEqualTo(Foo.class);
	}

	@Test
	void payloadTypeInferredWithAmqpMessageHeaderAccessor() throws Exception {
		MessagingMessageListenerAdapter listener =
				getSimpleInstance("withAmqpHeaderAccessor", Order.class, AmqpMessageHeaderAccessor.class);
		listener.setMessageConverter(new JacksonJsonMessageConverter());
		listener.onMessage(createOrderMessage(), mock());
		assertThat(this.sample.payload).isEqualTo(new Order("book"));
	}

	@Test
	void payloadTypeInferredWithMessageHeaderAccessor() throws Exception {
		MessagingMessageListenerAdapter listener =
				getSimpleInstance("withHeaderAccessor", Order.class, MessageHeaderAccessor.class);
		listener.setMessageConverter(new JacksonJsonMessageConverter());
		listener.onMessage(createOrderMessage(), mock());
		assertThat(this.sample.payload).isEqualTo(new Order("book"));
	}

	@Test
	void payloadTypeInferredWithCustomMessageHeaderAccessor() throws Exception {
		MessagingMessageListenerAdapter listener =
				getSimpleInstance("withCustomHeaderAccessor", Order.class, OrderHeaderAccessor.class);
		listener.setMessageConverter(new JacksonJsonMessageConverter());
		listener.onMessage(createOrderMessage(), mock());
		assertThat(this.sample.payload).isEqualTo(new Order("book"));
	}

	@Test
	void headerAccessorAloneIsNotPayload() throws Exception {
		MessagingMessageListenerAdapter listener =
				getSimpleInstance("withHeaderAccessorOnly", AmqpMessageHeaderAccessor.class);
		listener.setMessageConverter(new JacksonJsonMessageConverter());
		listener.onMessage(createOrderMessage(), mock());
		assertThat(this.sample.headerAccessor.getContentType()).hasToString("application/json");
	}

	@Test
	void batchPayloadTypeInferredWithHeaderAccessor() {
		BatchMessagingMessageListenerAdapter listener =
				createBatchInstance(ReflectionUtils.findMethod(SampleBean.class, "withOrderBatchAndHeaderAccessor",
						List.class, MessageHeaderAccessor.class));
		listener.setMessageConverter(new JacksonJsonMessageConverter());
		listener.onMessageBatch(List.of(createOrderMessage()), mock());
		assertThat(this.sample.batchPayloads).containsExactly(new Order("book"));
	}

	@Test
	void asyncBatchAcksOnlyOutstandingDeliveries() throws Exception {
		BatchMessagingMessageListenerAdapter listener = getBatchInstance("asyncOrderBatch");
		listener.containerAckMode(AcknowledgeMode.MANUAL);
		listener.setMessageConverter(new JacksonJsonMessageConverter());
		Channel channel = mock();

		listener.onMessageBatch(List.of(orderFragment(1, "book"), orderFragment(1, "pen"),
				invalidOrder(2), orderFragment(3, "paper")), channel);

		assertThat(this.sample.batchPayloads).containsExactly(new Order("book"), new Order("pen"), new Order("paper"));
		verify(channel).basicReject(2, false);
		verify(channel, never()).basicAck(anyLong(), anyBoolean());
		this.sample.batchResult.complete(null);
		verify(channel).basicAck(1, false);
		verify(channel).basicAck(3, false);
		verifyNoMoreInteractions(channel);
	}

	@Test
	void asyncBatchAcksEachDeliveryOnceWhenListenerClearsMessages() throws Exception {
		BatchMessagingMessageListenerAdapter listener = getBatchInstance("clearAmqpBatch");
		listener.containerAckMode(AcknowledgeMode.MANUAL);
		Channel channel = mock();

		listener.onMessageBatch(new ArrayList<>(List.of(orderFragment(1, "book"), orderFragment(1, "pen"),
				orderFragment(2, "paper"))), channel);

		verify(channel).basicAck(1, false);
		verify(channel).basicAck(2, false);
		verifyNoMoreInteractions(channel);
	}

	@Test
	void asyncBatchFailureRejectsEachDeliveryOnce() throws Exception {
		BatchMessagingMessageListenerAdapter listener = getBatchInstance("asyncOrderBatch");
		listener.containerAckMode(AcknowledgeMode.MANUAL);
		listener.setMessageConverter(new JacksonJsonMessageConverter());
		Channel channel = mock();

		listener.onMessageBatch(List.of(orderFragment(1, "book"), invalidOrder(1), invalidOrder(1),
				orderFragment(2, "paper"), orderFragment(2, "pen")), channel);
		this.sample.batchResult.completeExceptionally(new IllegalStateException("Order processing failed"));

		verify(channel).basicReject(1, false);
		verify(channel).basicReject(2, true);
		verifyNoMoreInteractions(channel);
	}

	@Test
	void monoBatchAcksDebatchedAmqpMessagesOnce() throws Exception {
		BatchMessagingMessageListenerAdapter listener = getBatchInstance("asyncAmqpBatch");
		listener.containerAckMode(AcknowledgeMode.MANUAL);
		Channel channel = mock();

		listener.onMessageBatch(List.of(orderFragment(1, "book"), orderFragment(1, "pen")), channel);

		verify(channel).basicAck(1, false);
		verifyNoMoreInteractions(channel);
	}

	@Test
	public void genericMessageTest2() throws Exception {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("{ \"foo\" : \"bar\" }");
		Channel channel = mock(Channel.class);
		MessagingMessageListenerAdapter listener = getSimpleInstance("withGenericMessageFooType", Message.class);
		listener.setMessageConverter(new JacksonJsonMessageConverter());
		message.getMessageProperties().setContentType("application/json");
		listener.onMessage(message, channel);
		assertThat(this.sample.payload.getClass()).isEqualTo(Foo.class);
	}

	@Test
	public void genericMessageTest3() throws Exception {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("{ \"foo\" : \"bar\" }");
		Channel channel = mock(Channel.class);
		MessagingMessageListenerAdapter listener = getSimpleInstance("withNonGenericMessage", Message.class);
		listener.setMessageConverter(new JacksonJsonMessageConverter());
		message.getMessageProperties().setContentType("application/json");
		listener.onMessage(message, channel);
		assertThat(this.sample.payload.getClass()).isEqualTo(LinkedHashMap.class);
	}

	@Test
	public void batchAmqpMessagesTest() {
		// given
		org.springframework.amqp.core.Message message1 = MessageTestUtils.createTextMessage("{ \"foo1\" : \"bar1\" }");
		message1.getMessageProperties().setContentType("application/json");
		Channel channel = mock(Channel.class);
		BatchMessagingMessageListenerAdapter listener = getBatchInstance("withAmqpMessageBatch");
		listener.setMessageConverter(new JacksonJsonMessageConverter());

		// when
		listener.onMessageBatch(List.of(message1), channel);

		// then
		assertThat(this.sample.batchPayloads.get(0).getClass()).isEqualTo(String.class);
	}

	@Test
	public void batchTypedMessagesTest() {
		// given
		org.springframework.amqp.core.Message message1 = MessageTestUtils.createTextMessage("{ \"foo1\" : \"bar1\" }");
		message1.getMessageProperties().setContentType("application/json");
		Channel channel = mock(Channel.class);
		BatchMessagingMessageListenerAdapter listener = getBatchInstance("withTypedMessageBatch");
		listener.setMessageConverter(new JacksonJsonMessageConverter());

		// when
		listener.onMessageBatch(List.of(message1), channel);

		// then
		assertThat(this.sample.batchPayloads.get(0).getClass()).isEqualTo(Foo.class);
	}

	@Test
	public void batchTypedObjectTest() {
		// given
		org.springframework.amqp.core.Message message1 = MessageTestUtils.createTextMessage("{ \"foo1\" : \"bar1\" }");
		message1.getMessageProperties().setContentType("application/json");
		Channel channel = mock(Channel.class);
		BatchMessagingMessageListenerAdapter listener = getBatchInstance("withFooBatch");
		listener.setMessageConverter(new JacksonJsonMessageConverter());

		// when
		listener.onMessageBatch(List.of(message1), channel);

		// then
		assertThat(this.sample.batchPayloads.get(0).getClass()).isEqualTo(Foo.class);
	}

	@Test
	void errorHandlerAfterConversionEx() throws Exception {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("foo");
		Channel channel = mock(Channel.class);
		AtomicBoolean ehCalled = new AtomicBoolean();
		MessagingMessageListenerAdapter listener = getSimpleInstance("fail",
				(amqpMessage, channel1, message1, exception) -> {
					ehCalled.set(true);
					return null;
				}, false, String.class);
		listener.setMessageConverter(new MessageConverter() {

			@Override
			public org.springframework.amqp.core.Message toMessage(Object object, MessageProperties messageProperties)
					throws MessageConversionException {

				return null;
			}

			@Override
			public Object fromMessage(org.springframework.amqp.core.Message message) throws MessageConversionException {
				throw new MessageConversionException("test");
			}
		});
		listener.onMessage(message, channel);
		assertThat(ehCalled.get()).isTrue();
	}

	@Test
	void errorHandlerAfterConversionExWithResult() throws Exception {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("foo");
		Channel channel = mock(Channel.class);
		AtomicBoolean ehCalled = new AtomicBoolean();
		MessagingMessageListenerAdapter listener = getSimpleInstance("fail",
				(amqpMessage, channel1, message1, exception) -> {
					ehCalled.set(true);
					return "foo";
				}, false, String.class);
		listener.setMessageConverter(new MessageConverter() {

			@Override
			public org.springframework.amqp.core.Message toMessage(Object object, MessageProperties messageProperties)
					throws MessageConversionException {

				return new org.springframework.amqp.core.Message(((String) object).getBytes(), messageProperties);
			}

			@Override
			public Object fromMessage(org.springframework.amqp.core.Message message) throws MessageConversionException {
				throw new MessageConversionException("test");
			}
		});
		listener.setResponseAddress("foo/bar");
		listener.onMessage(message, channel);
		verify(channel).basicPublish(any(), any(), anyBoolean(), any(), any());
		assertThat(ehCalled.get()).isTrue();
	}

	@Test
	void acknowledgeOnErrorDefaultAutoAcksInManualMode() throws Exception {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("manualAcknowledgeOnErrorDefault");
		Channel channel = mock(Channel.class);
		MessagingMessageListenerAdapter listener = getSimpleInstance("fail",
				(amqpMessage, ch, msg, ex) -> null, false, String.class);
		listener.containerAckMode(AcknowledgeMode.MANUAL);
		listener.onMessage(message, channel);
		verify(channel).basicAck(message.getMessageProperties().getDeliveryTag(), false);
	}

	@Test
	void acknowledgeOnErrorFalseSkipsAutoAckInManualMode() throws Exception {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("manualAcknowledgeOnErrorFalse");
		Channel channel = mock(Channel.class);
		MessagingMessageListenerAdapter listener = getSimpleInstance("fail",
				(amqpMessage, ch, msg, ex) -> null, false, String.class);
		listener.containerAckMode(AcknowledgeMode.MANUAL);
		listener.setAcknowledgeOnError(false);
		listener.onMessage(message, channel);
		verify(channel, never()).basicAck(message.getMessageProperties().getDeliveryTag(), false);
	}

	@Test
	void errorHandlerAfterConversionExWithReturnEx() throws Exception {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("foo");
		Channel channel = mock(Channel.class);
		MessagingMessageListenerAdapter listener = getSimpleInstance("fail", null, true, String.class);
		class MC extends SimpleMessageConverter {

			@Override
			public Object fromMessage(org.springframework.amqp.core.Message message) throws MessageConversionException {
				throw new MessageConversionException("test");
			}

		}
		listener.setMessageConverter(new MC());
		listener.setResponseAddress("foo/bar");
		listener.onMessage(message, channel);
		verify(channel).basicPublish(any(), any(), anyBoolean(), any(), any());
	}

	@Test
	void maySettleDeliveryOnlyWhenTheListenerHasTheChannel() {
		// The listener method cannot settle a delivery without a 'Channel' argument.
		assertThat(getSimpleInstance("fail", String.class).maySettleDelivery()).isFalse();
		assertThat(getSimpleInstance("withChannel", String.class, Channel.class).maySettleDelivery()).isTrue();

		// The error handler is given the channel as well.
		assertThat(getSimpleInstance("fail", mock(RabbitListenerErrorHandler.class), false, String.class)
				.maySettleDelivery())
				.isTrue();

		// In the manual ack mode the message is acknowledged for an error handler returning nothing.
		MessagingMessageListenerAdapter manualAckAdapter = getSimpleInstance("fail", String.class);
		manualAckAdapter.containerAckMode(AcknowledgeMode.MANUAL);
		assertThat(manualAckAdapter.maySettleDelivery()).isTrue();

		// An async reply is acknowledged when it completes.
		assertThat(getSimpleInstance("asyncFail", String.class).maySettleDelivery()).isTrue();

		// A '@RabbitHandler' method is not known upfront.
		assertThat(getMultiInstance("fail", "wrongParam", false, String.class, Integer.class).maySettleDelivery())
				.isTrue();

		// A batch adapter rejects a message it fails to convert.
		assertThat(getBatchInstance("withFooBatch").maySettleDelivery()).isTrue();
	}

	@Test
	public void asyncObservationPropagation() throws Exception {
		SimpleTracer tracer = new SimpleTracer();
		Propagator propagator = createPropagator(tracer);
		TestObservationRegistry registry = createObservationRegistry(tracer, propagator);

		Channel channel = mock();
		MessagingMessageListenerAdapter listener = getSimpleInstance("asyncEcho", String.class);
		listener.setupObservationRegistry(registry, "testListener");

		org.springframework.amqp.core.Message message =
				org.springframework.amqp.core.MessageBuilder.withBody("testPayload".getBytes())
						.setReplyTo("testExchange/testRoutingKey")
						.setHeader("X-B3-TraceId", TRACE_ID)
						.setHeader("X-B3-SpanId", SPAN_ID)
						.build();

		RabbitMessageReceiverContext receiverContext = new RabbitMessageReceiverContext(message, "testListener");
		Observation receiverObservation = RabbitListenerObservation.LISTENER_OBSERVATION.observation(null,
				RabbitListenerObservation.DefaultRabbitListenerObservationConvention.INSTANCE,
				() -> receiverContext, registry);
		receiverObservation.observeChecked(() -> listener.onMessage(message, channel));

		ArgumentCaptor<BasicProperties> propsCaptor = ArgumentCaptor.captor();
		await().untilAsserted(() ->
				verify(channel)
						.basicPublish(eq("testExchange"), eq("testRoutingKey"), eq(false), propsCaptor.capture(), any()));

		BasicProperties props = propsCaptor.getValue();
		assertThat(props.getHeaders()).containsKey("X-B3-TraceId");
		String sentTraceId = props.getHeaders().get("X-B3-TraceId").toString();
		assertThat(sentTraceId).isEqualTo(TRACE_ID);

		await().untilAsserted(() -> assertThat(tracer.getSpans()).hasSize(2));
		Deque<SimpleSpan> spans = tracer.getSpans();
		assertThat(spans).allMatch(span -> span.context().traceId().equals(TRACE_ID));
	}

	@Test
	public void syncObservationPropagation() throws Exception {
		SimpleTracer tracer = new SimpleTracer();
		Propagator propagator = createPropagator(tracer);
		TestObservationRegistry registry = createObservationRegistry(tracer, propagator);

		Channel channel = mock();
		MessagingMessageListenerAdapter listener = getSimpleInstance("echo", Message.class);
		listener.setupObservationRegistry(registry, "testListener");

		org.springframework.amqp.core.Message message =
				org.springframework.amqp.core.MessageBuilder.withBody("testPayload".getBytes())
						.setReplyTo("testExchange/testRoutingKey")
						.setHeader("X-B3-TraceId", TRACE_ID)
						.setHeader("X-B3-SpanId", SPAN_ID)
						.build();

		RabbitMessageReceiverContext receiverContext = new RabbitMessageReceiverContext(message, "testListener");
		Observation receiverObservation = RabbitListenerObservation.LISTENER_OBSERVATION.observation(null,
				RabbitListenerObservation.DefaultRabbitListenerObservationConvention.INSTANCE,
				() -> receiverContext, registry);
		receiverObservation.observeChecked(() -> listener.onMessage(message, channel));

		ArgumentCaptor<BasicProperties> propsCaptor = ArgumentCaptor.captor();
		verify(channel)
				.basicPublish(eq("testExchange"), eq("testRoutingKey"), eq(false), propsCaptor.capture(), any());

		BasicProperties props = propsCaptor.getValue();
		assertThat(props.getHeaders()).containsKey("X-B3-TraceId");
		String sentTraceId = props.getHeaders().get("X-B3-TraceId").toString();
		assertThat(sentTraceId).isEqualTo(TRACE_ID);
	}

	@Test
	public void observationDisabledDoesNotPropagateTracingHeaders() throws Exception {
		SimpleTracer tracer = new SimpleTracer();
		Propagator propagator = createPropagator(tracer);
		TestObservationRegistry registry = createObservationRegistry(tracer, propagator);

		Channel channel = mock();
		MessagingMessageListenerAdapter listener = getSimpleInstance("echo", Message.class);

		org.springframework.amqp.core.Message message =
				org.springframework.amqp.core.MessageBuilder.withBody("testPayload".getBytes())
						.setReplyTo("testExchange/testRoutingKey")
						.setHeader("X-B3-TraceId", TRACE_ID)
						.setHeader("X-B3-SpanId", SPAN_ID)
						.build();

		RabbitMessageReceiverContext receiverContext = new RabbitMessageReceiverContext(message, "testListener");
		Observation receiverObservation = RabbitListenerObservation.LISTENER_OBSERVATION.observation(null,
				RabbitListenerObservation.DefaultRabbitListenerObservationConvention.INSTANCE,
				() -> receiverContext, registry);
		receiverObservation.observeChecked(() -> listener.onMessage(message, channel));

		ArgumentCaptor<BasicProperties> propsCaptor = ArgumentCaptor.captor();
		verify(channel)
				.basicPublish(eq("testExchange"), eq("testRoutingKey"), eq(false), propsCaptor.capture(), any());

		BasicProperties props = propsCaptor.getValue();
		assertThat(props.getHeaders()).doesNotContainKey("X-B3-TraceId");
	}

	@Test
	public void asyncObservationErrorOnFailure() throws Exception {
		SimpleTracer tracer = new SimpleTracer();
		Propagator propagator = createPropagator(tracer);
		TestObservationRegistry registry = createObservationRegistry(tracer, propagator);

		Channel channel = mock();
		MessagingMessageListenerAdapter listener = getSimpleInstance("asyncFail", String.class);
		listener.setupObservationRegistry(registry, "testListener");

		var message = new org.springframework.amqp.core.Message("testPayload".getBytes());

		RabbitMessageReceiverContext receiverContext = new RabbitMessageReceiverContext(message, "testListener");
		Observation receiverObservation = RabbitListenerObservation.LISTENER_OBSERVATION.observation(null,
				RabbitListenerObservation.DefaultRabbitListenerObservationConvention.INSTANCE,
				() -> receiverContext, registry);
		receiverObservation.observeChecked(() -> listener.onMessage(message, channel));

		await().untilAsserted(() -> assertThat(receiverContext.getError()).isInstanceOf(IllegalArgumentException.class));
	}

	@Test
	void asyncReplyFailureRejectsDelivery() throws Exception {
		Channel channel = mock();
		MessagingMessageListenerAdapter listener = getSimpleInstance("asyncEcho", String.class);
		listener.containerAckMode(AcknowledgeMode.MANUAL);
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("noReplyTo");
		message.getMessageProperties().setDeliveryTag(42L);
		listener.onMessage(message, channel);
		await().untilAsserted(() -> verify(channel).basicReject(42L, true));
		verify(channel, never()).basicAck(anyLong(), anyBoolean());
	}

	@Test
	public void buildMessageWithMessageInstanceAndDefaultConverter() {

		MessagingMessageListenerAdapter listener = getSimpleInstance("echo", Message.class);

		org.springframework.amqp.core.Message message = new org.springframework.amqp.core.Message("Hello World".getBytes(StandardCharsets.UTF_8));
		org.springframework.amqp.core.Message replyMessage = listener.buildMessage(null, message, null);

		assertThat(replyMessage).as("reply should never be null").isNotNull();
		assertThat(new String(replyMessage.getBody())).isEqualTo("Hello World");
	}

	@Test
	public void buildMessageWithoutConverterThrowsException() {

		MessagingMessageListenerAdapter listener = getSimpleInstance("echo", Message.class);
		listener.setMessageConverter(null);

		assertThatExceptionOfType(org.springframework.messaging.converter.MessageConversionException.class)
				.isThrownBy(() -> listener.buildMessage(null, null, null));
	}

	@Test
	public void buildMessageWithDefaultConverter() {

		MessagingMessageListenerAdapter listener = getSimpleInstance("echo", Message.class);

		org.springframework.amqp.core.Message replyMessage = listener.buildMessage(null, null, null);

		assertThat(replyMessage).as("reply should never be null").isNotNull();
		assertThat(replyMessage.getBody()).isEmpty();
	}

	private static Propagator createPropagator(SimpleTracer tracer) {
		return new Propagator() {

			@Override
			public List<String> fields() {
				return List.of("X-B3-TraceId", "X-B3-SpanId");
			}

			@Override
			public <C> void inject(TraceContext context, @Nullable C carrier, Setter<C> setter) {
				setter.set(carrier, "X-B3-TraceId", context.traceId());
				setter.set(carrier, "X-B3-SpanId", context.spanId());
			}

			@Override
			public <C> Span.Builder extract(C carrier, Getter<C> getter) {
				String traceId = getter.get(carrier, "X-B3-TraceId");
				String spanId = getter.get(carrier, "X-B3-SpanId");
				if (traceId != null) {
					TraceContext parent = tracer.traceContextBuilder()
							.traceId(traceId)
							.spanId(spanId != null ? spanId : "0000000000000001")
							.build();
					return tracer.spanBuilder().setParent(parent);
				}
				return tracer.spanBuilder();
			}

		};
	}

	private static TestObservationRegistry createObservationRegistry(SimpleTracer tracer, Propagator propagator) {
		TestObservationRegistry registry = TestObservationRegistry.create();
		registry.observationConfig().observationHandler(
				new ObservationHandler.FirstMatchingCompositeObservationHandler(
						new PropagatingSenderTracingObservationHandler<>(tracer, propagator),
						new PropagatingReceiverTracingObservationHandler<>(tracer, propagator),
						new DefaultTracingObservationHandler(tracer)));
		return registry;
	}

	protected MessagingMessageListenerAdapter getSimpleInstance(String methodName, Class<?>... parameterTypes) {
		return getSimpleInstance(methodName, null, false, parameterTypes);
	}

	protected MessagingMessageListenerAdapter getSimpleInstance(String methodName, RabbitListenerErrorHandler eh,
			boolean returnEx, Class<?>... parameterTypes) {

		Method m = ReflectionUtils.findMethod(SampleBean.class, methodName, parameterTypes);
		return createInstance(m, returnEx, eh);
	}

	protected MessagingMessageListenerAdapter getSimpleInstance(String methodName, boolean returnExceptions,
			Class<?>... parameterTypes) {
		Method m = ReflectionUtils.findMethod(SampleBean.class, methodName, parameterTypes);
		return createInstance(m, returnExceptions);
	}

	protected MessagingMessageListenerAdapter createInstance(Method m, boolean returnExceptions) {
		return createInstance(m, returnExceptions, null);
	}

	protected MessagingMessageListenerAdapter createInstance(Method m, boolean returnExceptions,
			RabbitListenerErrorHandler eh) {

		MessagingMessageListenerAdapter adapter = new MessagingMessageListenerAdapter(null, m, returnExceptions, eh);
		adapter.setHandlerAdapter(new HandlerAdapter(factory.createInvocableHandlerMethod(sample, m)));
		return adapter;
	}

	protected MessagingMessageListenerAdapter getMultiInstance(String methodName1, String methodName2,
			boolean returnExceptions, Class<?> m1ParameterType, Class<?> m2ParameterType) {
		Method m1 = ReflectionUtils.findMethod(SampleBean.class, methodName1, m1ParameterType);
		Method m2 = ReflectionUtils.findMethod(SampleBean.class, methodName2, m2ParameterType);
		return createMultiInstance(m1, m2, returnExceptions);
	}

	protected MessagingMessageListenerAdapter createMultiInstance(Method m1, Method m2, boolean returnExceptions) {
		MessagingMessageListenerAdapter adapter = new MessagingMessageListenerAdapter(null, null, returnExceptions, null);
		List<InvocableHandlerMethod> methods = new ArrayList<>();
		methods.add(this.factory.createInvocableHandlerMethod(sample, m1));
		methods.add(this.factory.createInvocableHandlerMethod(sample, m2));
		DelegatingInvocableHandler handler = new DelegatingInvocableHandler(methods, this.sample, null, null);
		adapter.setHandlerAdapter(new HandlerAdapter(handler));
		return adapter;
	}

	protected BatchMessagingMessageListenerAdapter getBatchInstance(String methodName) {
		Method m = ReflectionUtils.findMethod(SampleBean.class, methodName, List.class);
		return createBatchInstance(m);
	}

	protected BatchMessagingMessageListenerAdapter createBatchInstance(Method m) {
		BatchMessagingMessageListenerAdapter adapter = new BatchMessagingMessageListenerAdapter(null, m, false, null, null);
		adapter.setHandlerAdapter(new HandlerAdapter(factory.createInvocableHandlerMethod(sample, m)));
		return adapter;
	}

	private static org.springframework.amqp.core.Message createOrderMessage() {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage("{ \"item\" : \"book\" }");
		message.getMessageProperties().setContentType("application/json");
		return message;
	}

	private static org.springframework.amqp.core.Message orderFragment(long tag, String item) {
		return orderMessage(tag, "{\"item\":\"" + item + "\"}");
	}

	private static org.springframework.amqp.core.Message invalidOrder(long tag) {
		return orderMessage(tag, "invalid");
	}

	private static org.springframework.amqp.core.Message orderMessage(long tag, String json) {
		org.springframework.amqp.core.Message message = MessageTestUtils.createTextMessage(json);
		message.getMessageProperties().setContentType("application/json");
		message.getMessageProperties().setDeliveryTag(tag);
		return message;
	}

	private void initializeFactory(DefaultMessageHandlerMethodFactory factory) {
		factory.setBeanFactory(new StaticListableBeanFactory());
		factory.afterPropertiesSet();
	}

	private static class SampleBean {

		private Object payload;

		private List<Object> batchPayloads;

		private final CompletableFuture<Void> batchResult = new CompletableFuture<>();

		private AmqpMessageHeaderAccessor headerAccessor;

		SampleBean() {
		}

		@SuppressWarnings("unused")
		public Message<String> echo(Message<String> input) {
			return MessageBuilder.withPayload(input.getPayload())
					.setHeader(AmqpHeaders.TYPE, "reply")
					.build();
		}

		@SuppressWarnings("unused")
		public CompletableFuture<String> asyncEcho(String input) {
			return CompletableFuture.supplyAsync(() -> "reply:" + input);
		}

		@SuppressWarnings("unused")
		public void fail(String input) {
			throw new IllegalArgumentException("Expected test exception");
		}

		@SuppressWarnings("unused")
		public void withChannel(String input, Channel channel) {
			this.payload = input;
		}

		@SuppressWarnings("unused")
		public CompletableFuture<Void> asyncFail(String input) {
			return CompletableFuture.failedFuture(new IllegalArgumentException("Expected test exception"));
		}

		@SuppressWarnings("unused")
		public void wrongParam(Integer i) {
			throw new IllegalArgumentException("Should not have been called");
		}

		@SuppressWarnings("unused")
		public void withGenericMessageAnyType(Message<?> message) {
			this.payload = message.getPayload();
		}

		@SuppressWarnings("unused")
		public void withFoo(Foo foo) {
			this.payload = foo;
		}

		@SuppressWarnings("unused")
		public void withGenericMessageFooType(Message<Foo> message) {
			this.payload = message.getPayload();
		}

		@SuppressWarnings("unused")
		public void withNonGenericMessage(@SuppressWarnings("rawtypes") Message message) {
			this.payload = message.getPayload();
		}

		@SuppressWarnings("unused")
		public void withAmqpMessageBatch(List<org.springframework.amqp.core.Message> messageBatch) {
			this.batchPayloads = messageBatch.stream().map(m -> new String(m.getBody())).collect(Collectors.toList());
		}

		@SuppressWarnings("unused")
		public void withTypedMessageBatch(List<Message<Foo>> messageBatch) {
			this.batchPayloads = messageBatch.stream().map(Message::getPayload).collect(Collectors.toList());
		}

		@SuppressWarnings("unused")
		public void withFooBatch(List<Foo> messageBatch) {
			this.batchPayloads = new ArrayList<>(messageBatch);
		}

		@SuppressWarnings("unused")
		public String failWithReturn(Integer input) {
			throw new IllegalArgumentException("Expected test exception");
		}

		@SuppressWarnings("unused")
		public void withHeaders(Foo foo, @Headers Map<String, Object> headers) {
		}

		@SuppressWarnings("unused")
		public void withAmqpHeaderAccessor(Order order, AmqpMessageHeaderAccessor headerAccessor) {
			this.payload = order;
		}

		@SuppressWarnings("unused")
		public void withHeaderAccessor(Order order, MessageHeaderAccessor headerAccessor) {
			this.payload = order;
		}

		@SuppressWarnings("unused")
		public void withCustomHeaderAccessor(Order order, OrderHeaderAccessor headerAccessor) {
			this.payload = order;
		}

		@SuppressWarnings("unused")
		public void withHeaderAccessorOnly(AmqpMessageHeaderAccessor headerAccessor) {
			this.headerAccessor = headerAccessor;
		}

		@SuppressWarnings("unused")
		public void withOrderBatchAndHeaderAccessor(List<Order> orders, MessageHeaderAccessor headerAccessor) {
			this.batchPayloads = new ArrayList<>(orders);
		}

		public CompletableFuture<Void> asyncOrderBatch(List<Order> orders) {
			this.batchPayloads = new ArrayList<>(orders);
			return this.batchResult;
		}

		public CompletableFuture<Void> clearAmqpBatch(List<org.springframework.amqp.core.Message> orders) {
			orders.clear();
			return CompletableFuture.completedFuture(null);
		}

		public Mono<Void> asyncAmqpBatch(List<org.springframework.amqp.core.Message> orders) {
			return Mono.empty();
		}

	}

	private record Order(String item) {

	}

	public static final class OrderHeaderAccessor extends MessageHeaderAccessor {

		private OrderHeaderAccessor(Message<?> message) {
			super(message);
		}

		public static OrderHeaderAccessor wrap(Message<?> message) {
			return new OrderHeaderAccessor(message);
		}

	}

	private static final class Foo {

		private String foo;

		@SuppressWarnings("unused")
		public String getFoo() {
			return this.foo;
		}

		@SuppressWarnings("unused")
		public void setFoo(String foo) {
			this.foo = foo;
		}

	}

}
