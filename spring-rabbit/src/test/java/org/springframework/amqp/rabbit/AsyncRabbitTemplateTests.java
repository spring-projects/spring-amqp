/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbit;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junitpioneer.jupiter.RetryingTest;

import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Address;
import org.springframework.amqp.core.AmqpMessageReturnedException;
import org.springframework.amqp.core.AmqpReplyTimeoutException;
import org.springframework.amqp.core.AnonymousQueue;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory.ConfirmType;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.junit.RabbitAvailable;
import org.springframework.amqp.rabbit.listener.AbstractMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.adapter.MessageListenerAdapter;
import org.springframework.amqp.rabbit.listener.adapter.ReplyingMessageListener;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.amqp.support.converter.SimpleMessageConverter;
import org.springframework.amqp.support.postprocessor.GUnzipPostProcessor;
import org.springframework.amqp.support.postprocessor.GZipPostProcessor;
import org.springframework.amqp.utils.test.TestUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

/**
 * @author Gary Russell
 * @author Artem Bilan
 * @author Ben Efrati
 *
 * @since 1.6
 */
@SpringJUnitConfig
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
@RabbitAvailable
public class AsyncRabbitTemplateTests {

	@Autowired
	private AsyncRabbitTemplate asyncTemplate;

	@Autowired
	private AsyncRabbitTemplate asyncDirectTemplate;

	@Autowired
	private Queue requests;

	@Autowired
	private AtomicReference<CountDownLatch> latch;

	private final Message fooMessage = new SimpleMessageConverter().toMessage("foo", new MessageProperties());

	@BeforeAll
	static void setup() {
		Awaitility.setDefaultTimeout(Duration.ofSeconds(30));
	}

	@Test
	public void testConvert1Arg() {
		final AtomicBoolean mppCalled = new AtomicBoolean();
		CompletableFuture<String> future = this.asyncTemplate.convertSendAndReceive("foo", m -> {
			mppCalled.set(true);
			return m;
		});
		checkConverterResult(future, "FOO");
		assertThat(mppCalled.get()).isTrue();
	}

	@Test
	public void testConvert1ArgDirect() {
		this.latch.set(new CountDownLatch(1));
		CompletableFuture<String> future1 = this.asyncDirectTemplate.convertSendAndReceive("foo");
		CompletableFuture<String> future2 = this.asyncDirectTemplate.convertSendAndReceive("bar");
		this.latch.get().countDown();
		checkConverterResult(future1, "FOO");
		checkConverterResult(future2, "BAR");
		this.latch.set(null);
		waitForZeroInUseConsumers();
		assertThat(
				TestUtils.<AtomicInteger>getPropertyValue(this.asyncDirectTemplate, "directReplyToContainer.consumerCount")
						.get())
				.isEqualTo(2);
		final String missingQueue = UUID.randomUUID().toString();
		this.asyncDirectTemplate.convertSendAndReceive("", missingQueue, "foo"); // send to nowhere
		this.asyncDirectTemplate.stop(); // should clear the inUse channel map
		waitForZeroInUseConsumers();
		this.asyncDirectTemplate.start();
		this.asyncDirectTemplate.setReceiveTimeout(1);
		this.asyncDirectTemplate.convertSendAndReceive("", missingQueue, "foo"); // send to nowhere
		waitForZeroInUseConsumers();

		this.asyncDirectTemplate.setReceiveTimeout(10000);
		this.asyncDirectTemplate.convertSendAndReceive("", missingQueue, "foo").cancel(true);
		waitForZeroInUseConsumers();
	}

	@Test
	public void testConvert2Args() {
		CompletableFuture<String> future = this.asyncTemplate.convertSendAndReceive(this.requests.getName(), "foo");
		checkConverterResult(future, "FOO");
	}

	@Test
	public void testConvert3Args() {
		CompletableFuture<String> future = this.asyncTemplate.convertSendAndReceive("", this.requests.getName(), "foo");
		checkConverterResult(future, "FOO");
	}

	@Test
	public void testConvert4Args() {
		CompletableFuture<String> future = this.asyncTemplate.convertSendAndReceive("", this.requests.getName(), "foo",
				message -> {
					String body = new String(message.getBody());
					return new Message((body + "bar").getBytes(), message.getMessageProperties());
				});
		checkConverterResult(future, "FOOBAR");
	}

	@Test
	void directReplyToSendsReplacementMessage() {
		MessagePostProcessor processor =
				message -> new Message("updated".getBytes(StandardCharsets.UTF_8), message.getMessageProperties());

		String queue = this.requests.getName();
		checkConverterResult(this.asyncTemplate.convertSendAndReceive("", queue, "order", processor), "UPDATED");
		checkConverterResult(this.asyncDirectTemplate.convertSendAndReceive("", queue, "order", processor), "UPDATED");
	}

	@Test
	void directReplyToCorrelatesReplacementWithNewProperties() {
		this.asyncDirectTemplate.setReceiveTimeout(3000);
		CompletableFuture<String> future = this.asyncDirectTemplate.convertSendAndReceive("order",
				message -> new SimpleMessageConverter().toMessage("updated", new MessageProperties()));

		checkConverterResult(future, "UPDATED");
	}

	@Test
	void timeoutReportsReplacementMessage() {
		this.asyncTemplate.setReceiveTimeout(500);
		Message replacement = new SimpleMessageConverter().toMessage("noReply", new MessageProperties());
		CompletableFuture<String> future = this.asyncTemplate.convertSendAndReceive("order", message -> replacement);

		assertThat(future).failsWithin(Duration.ofSeconds(10))
				.withThrowableOfType(ExecutionException.class)
				.havingCause()
				.isInstanceOfSatisfying(AmqpReplyTimeoutException.class,
						ex -> assertThat(ex.getRequestMessage().getBody()).isEqualTo(replacement.getBody()));
	}

	@Test
	public void testMessage1Arg() throws Exception {
		CompletableFuture<Message> future = this.asyncTemplate.sendAndReceive(getFooMessage());
		checkMessageResult(future, "FOO");
	}

	@Test
	public void testMessage1ArgDirect() throws Exception {
		this.latch.set(new CountDownLatch(1));
		CompletableFuture<Message> future1 = this.asyncDirectTemplate.sendAndReceive(getFooMessage());
		CompletableFuture<Message> future2 = this.asyncDirectTemplate.sendAndReceive(getFooMessage());
		this.latch.get().countDown();
		Message reply1 = checkMessageResult(future1, "FOO");
		assertThat(reply1.getMessageProperties().getConsumerQueue()).isEqualTo(Address.AMQ_RABBITMQ_REPLY_TO);
		Message reply2 = checkMessageResult(future2, "FOO");
		assertThat(reply2.getMessageProperties().getConsumerQueue()).isEqualTo(Address.AMQ_RABBITMQ_REPLY_TO);
		this.latch.set(null);
		waitForZeroInUseConsumers();
		assertThat(
				TestUtils.<AtomicInteger>getPropertyValue(this.asyncDirectTemplate, "directReplyToContainer.consumerCount")
						.get())
				.isEqualTo(2);
		this.asyncDirectTemplate.stop();
		this.asyncDirectTemplate.start();
		assertThat(
				TestUtils.<AtomicInteger>getPropertyValue(this.asyncDirectTemplate, "directReplyToContainer.consumerCount")
						.get())
				.isZero();
	}

	private void waitForZeroInUseConsumers() {
		Map<?, ?> inUseConsumers =
				TestUtils.getPropertyValue(this.asyncDirectTemplate, "directReplyToContainer.inUseConsumerChannels");
		await().until(inUseConsumers::isEmpty);
	}

	@RetryingTest(10)
	public void testMessage2Args() throws Exception {
		CompletableFuture<Message> future = this.asyncTemplate.sendAndReceive(this.requests.getName(), getFooMessage());
		checkMessageResult(future, "FOO");
	}

	@RetryingTest(10)
	public void testMessage3Args() throws Exception {
		CompletableFuture<Message> future = this.asyncTemplate.sendAndReceive("", this.requests.getName(),
				getFooMessage());
		checkMessageResult(future, "FOO");
	}

	@Test
	public void testCancel() {
		CompletableFuture<String> future = this.asyncTemplate.convertSendAndReceive("foo");
		future.cancel(false);
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(asyncTemplate, "pending")).isEmpty();
	}

	@RetryingTest(10)
	public void testMessageCustomCorrelation() throws Exception {
		Message message = getFooMessage();
		message.getMessageProperties().setCorrelationId("foo");
		CompletableFuture<Message> future = this.asyncTemplate.sendAndReceive(message);
		Message result = checkMessageResult(future, "FOO");
		assertThat(result.getMessageProperties().getCorrelationId()).isEqualTo("foo");
	}

	private Message getFooMessage() {
		this.fooMessage.getMessageProperties().setCorrelationId(null);
		this.fooMessage.getMessageProperties().setReplyTo(null);
		return this.fooMessage;
	}

	@Test
	public void testReturn() {
		this.asyncTemplate.setMandatory(true);
		CompletableFuture<String> future = this.asyncTemplate.convertSendAndReceive(this.requests.getName() + "x",
				"foo");
		assertThat(future)
				.as("Expected exception")
				.failsWithin(Duration.ofSeconds(10))
				.withThrowableOfType(ExecutionException.class)
				.havingCause()
				.isInstanceOf(AmqpMessageReturnedException.class)
				.extracting(cause -> ((AmqpMessageReturnedException) cause).getRoutingKey())
				.isEqualTo(this.requests.getName() + "x");
	}

	@Test
	public void testReturnDirect() {
		this.asyncDirectTemplate.setMandatory(true);
		CompletableFuture<String> future = this.asyncDirectTemplate.convertSendAndReceive(this.requests.getName() + "x",
				"foo");

		assertThat(future)
				.as("Expected exception")
				.failsWithin(Duration.ofSeconds(10))
				.withThrowableOfType(ExecutionException.class)
				.havingCause()
				.isInstanceOf(AmqpMessageReturnedException.class)
				.extracting(cause -> ((AmqpMessageReturnedException) cause).getRoutingKey())
				.isEqualTo(this.requests.getName() + "x");
	}

	@Test
	void failedDirectSendReleasesConsumerForNextRequest() {
		RabbitTemplate template = this.asyncDirectTemplate.getRabbitTemplate();
		AmqpException failure = new AmqpException("Publish failed");
		MessagePostProcessor processor = message -> {
			throw failure;
		};
		template.addBeforePublishPostProcessors(processor);

		assertThatExceptionOfType(AmqpException.class)
				.isThrownBy(() -> this.asyncDirectTemplate.sendAndReceive(new Message(new byte[0])))
				.withCause(failure);
		assertThatExceptionOfType(AmqpException.class)
				.isThrownBy(() -> this.asyncDirectTemplate.convertSendAndReceive("order"))
				.withCause(failure);
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(this.asyncDirectTemplate, "pending")).isEmpty();

		template.removeBeforePublishPostProcessor(processor);
		checkConverterResult(this.asyncDirectTemplate.convertSendAndReceive("order"), "ORDER");
		assertThat(TestUtils.<AtomicInteger>getPropertyValue(this.asyncDirectTemplate,
				"directReplyToContainer.consumerCount")).hasValue(1);
	}

	@Test
	void failedSendWithFixedReplyQueueRemovesPendingRequests() {
		AmqpException failure = new AmqpException("Publish failed");
		this.asyncTemplate.getRabbitTemplate().addBeforePublishPostProcessors(message -> {
			throw failure;
		});

		assertThatThrownBy(() -> this.asyncTemplate.sendAndReceive(new Message(new byte[0]))).isSameAs(failure);
		assertThatThrownBy(() -> this.asyncTemplate.convertSendAndReceive("order")).isSameAs(failure);
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(this.asyncTemplate, "pending")).isEmpty();
	}

	@Test
	void failedChannelCheckoutRemovesPendingRequests() {
		this.asyncDirectTemplate.stop();

		assertThatIllegalStateException()
				.isThrownBy(() -> this.asyncDirectTemplate.sendAndReceive(new Message(new byte[0])));
		assertThatIllegalStateException().isThrownBy(() -> this.asyncDirectTemplate.convertSendAndReceive("order"));
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(this.asyncDirectTemplate, "pending")).isEmpty();
	}

	@Test
	void rejectedTimeoutTaskReleasesDirectReplyToConsumer() {
		TaskScheduler scheduler = mock(TaskScheduler.class);
		RejectedExecutionException failure = new RejectedExecutionException("Scheduler shut down");
		given(scheduler.schedule(any(Runnable.class), any(Instant.class))).willThrow(failure);
		this.asyncDirectTemplate.stop();
		this.asyncDirectTemplate.setTaskScheduler(scheduler);
		this.asyncDirectTemplate.start();

		assertThatThrownBy(() -> this.asyncDirectTemplate.convertSendAndReceive("noReply")).isSameAs(failure);
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(this.asyncDirectTemplate, "pending")).isEmpty();
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(this.asyncDirectTemplate,
				"directReplyToContainer.inUseConsumerChannels")).isEmpty();
	}

	@ParameterizedTest
	@ValueSource(booleans = {true, false})
	void postProcessorFailureBeforeRegistrationPreservesException(boolean directReplyTo) {
		AsyncRabbitTemplate template = directReplyTo ? this.asyncDirectTemplate : this.asyncTemplate;
		AmqpException failure = new AmqpException("Request processing failed");

		assertThatThrownBy(() -> template.convertSendAndReceive("order", message -> {
			throw failure;
		})).isSameAs(failure);
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(template, "pending")).isEmpty();
	}

	@Test
	void returnedDirectReplyToRequestReleasesItsConsumer() {
		this.asyncDirectTemplate.setMandatory(true);
		CompletableFuture<String> future =
				this.asyncDirectTemplate.convertSendAndReceive(this.requests.getName() + "x", "returned");

		assertThat(future).failsWithin(Duration.ofSeconds(10))
				.withThrowableOfType(ExecutionException.class)
				.havingCause()
				.isInstanceOf(AmqpMessageReturnedException.class);
		waitForZeroInUseConsumers();
	}

	@Test
	public void testConvertWithConfirm() {
		this.asyncTemplate.setEnableConfirms(true);
		RabbitConverterFuture<String> future = this.asyncTemplate.convertSendAndReceive("sleep");
		CompletableFuture<Boolean> confirm = future.getConfirm();
		assertThat(confirm).isNotNull()
				.succeedsWithin(Duration.ofSeconds(10))
				.isEqualTo(true);
		checkConverterResult(future, "SLEEP");
	}

	@RetryingTest(10)
	public void testMessageWithConfirm() throws Exception {
		this.asyncTemplate.setEnableConfirms(true);
		RabbitMessageFuture future = this.asyncTemplate
				.sendAndReceive(new SimpleMessageConverter().toMessage("sleep", new MessageProperties()));
		CompletableFuture<Boolean> confirm = future.getConfirm();
		assertThat(confirm).isNotNull()
				.succeedsWithin(Duration.ofSeconds(10))
				.isEqualTo(true);
		checkMessageResult(future, "SLEEP");
	}

	@Test
	public void testConvertWithConfirmDirect() {
		this.asyncDirectTemplate.setEnableConfirms(true);
		RabbitConverterFuture<String> future = this.asyncDirectTemplate.convertSendAndReceive("sleep");
		CompletableFuture<Boolean> confirm = future.getConfirm();
		assertThat(confirm).isNotNull()
				.succeedsWithin(Duration.ofSeconds(10))
				.isEqualTo(true);
		checkConverterResult(future, "SLEEP");
	}

	@RetryingTest(10)
	public void testMessageWithConfirmDirect() throws Exception {
		this.asyncDirectTemplate.setEnableConfirms(true);
		RabbitMessageFuture future = this.asyncDirectTemplate
				.sendAndReceive(new SimpleMessageConverter().toMessage("sleep", new MessageProperties()));
		CompletableFuture<Boolean> confirm = future.getConfirm();
		assertThat(confirm).isNotNull()
				.succeedsWithin(Duration.ofSeconds(10))
				.isEqualTo(true);
		checkMessageResult(future, "SLEEP");
	}

	@Test
	public void testReceiveTimeout() throws Exception {
		this.asyncTemplate.setReceiveTimeout(500);
		CompletableFuture<String> future = this.asyncTemplate.convertSendAndReceive("noReply");
		TheCallback callback = new TheCallback();
		future.whenComplete(callback);
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(this.asyncTemplate, "pending")).hasSize(1);
		assertThat(future)
				.as("Expected ExecutionException")
				.failsWithin(Duration.ofSeconds(10))
				.withThrowableOfType(ExecutionException.class)
				.withCauseInstanceOf(AmqpReplyTimeoutException.class);
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(this.asyncTemplate, "pending")).isEmpty();
		assertThat(callback.latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(callback.ex).isInstanceOf(AmqpReplyTimeoutException.class);
	}

	@Test
	public void testReplyAfterReceiveTimeout() throws Exception {
		this.asyncTemplate.setReceiveTimeout(100);
		RabbitConverterFuture<String> future = this.asyncTemplate.convertSendAndReceive("sleep");
		TheCallback callback = new TheCallback();
		future.whenComplete(callback);
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(this.asyncTemplate, "pending")).hasSize(1);

		assertThat(future)
				.as("Expected ExecutionException")
				.failsWithin(Duration.ofSeconds(10))
				.withThrowableOfType(ExecutionException.class)
				.withCauseInstanceOf(AmqpReplyTimeoutException.class);
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(this.asyncTemplate, "pending")).isEmpty();
		assertThat(callback.latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(callback.ex).isInstanceOf(AmqpReplyTimeoutException.class);

		/*
		 * Test there's no harm if the reply is received after the timeout. This
		 * is unlikely to happen because the future is removed from the pending
		 * map when it times out. However, there is a small race condition where
		 * the reply arrives at the same time as the timeout.
		 */
		future.complete("foo");
		assertThat(callback.result).isNull();
	}

	@Test
	public void testStopCancelled() throws Exception {
		this.asyncTemplate.setReceiveTimeout(5000);
		RabbitConverterFuture<String> future = this.asyncTemplate.convertSendAndReceive("noReply");
		TheCallback callback = new TheCallback();
		future.whenComplete(callback);
		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(this.asyncTemplate, "pending")).hasSize(1);
		this.asyncTemplate.stop();
		// Second stop() to be sure that it is idempotent
		this.asyncTemplate.stop();
		assertThat(future)
				.as("Expected CancellationException")
				.failsWithin(Duration.ofSeconds(10))
				.withThrowableOfType(CancellationException.class)
				.satisfies(e -> {
					assertThat(future.getNackCause()).isEqualTo("AsyncRabbitTemplate was stopped while waiting for reply");
					assertThat(future).isCancelled();
				});

		assertThat(TestUtils.<Map<?, ?>>getPropertyValue(this.asyncTemplate, "pending")).isEmpty();
		assertThat(callback.latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(TestUtils.<Object>getPropertyValue(this.asyncTemplate, "taskScheduler")).isNull();

		/*
		 * Test there's no harm if the reply is received after the cancel. This
		 * should never happen because the container is stopped before canceling
		 * and the future is removed from the pending map.
		 */
		future.complete("foo");
		assertThat(callback.result).isNull();
	}

	@Test
	public void testConversionException() {
		this.asyncTemplate.getRabbitTemplate().setMessageConverter(new SimpleMessageConverter() {

			@Override
			public Object fromMessage(Message message) throws MessageConversionException {
				throw new MessageConversionException("Failed to convert message");
			}
		});

		RabbitConverterFuture<String> replyFuture = this.asyncTemplate.convertSendAndReceive("conversionException");

		assertThat(replyFuture).failsWithin(Duration.ofSeconds(10))
				.withThrowableThat()
				.withCauseInstanceOf(MessageConversionException.class);
	}

	@Test
	void ctorCoverage() {
		AsyncRabbitTemplate template = new AsyncRabbitTemplate(mock(ConnectionFactory.class), "ex", "rk");
		assertThat(template).extracting(AsyncRabbitTemplate::getRabbitTemplate)
				.extracting("exchange")
				.isEqualTo("ex");
		assertThat(template).extracting(AsyncRabbitTemplate::getRabbitTemplate)
				.extracting("routingKey")
				.isEqualTo("rk");
		template = new AsyncRabbitTemplate(mock(ConnectionFactory.class), "ex", "rk", "rq");
		assertThat(template).extracting(AsyncRabbitTemplate::getRabbitTemplate)
				.extracting("exchange")
				.isEqualTo("ex");
		assertThat(template).extracting(AsyncRabbitTemplate::getRabbitTemplate)
				.extracting("routingKey")
				.isEqualTo("rk");
		assertThat(template)
				.extracting("replyAddress")
				.isEqualTo("rq");
		assertThat(template).extracting("container")
				.extracting("queueNames")
				.isEqualTo(new String[] {"rq"});
		template = new AsyncRabbitTemplate(mock(ConnectionFactory.class), "ex", "rk", "rq", "ra");
		assertThat(template).extracting(AsyncRabbitTemplate::getRabbitTemplate)
				.extracting("exchange")
				.isEqualTo("ex");
		assertThat(template).extracting(AsyncRabbitTemplate::getRabbitTemplate)
				.extracting("routingKey")
				.isEqualTo("rk");
		assertThat(template)
				.extracting("replyAddress")
				.isEqualTo("ra");
		assertThat(template).extracting("container")
				.extracting("queueNames")
				.isEqualTo(new String[] {"rq"});
		template = new AsyncRabbitTemplate(mock(RabbitTemplate.class), mock(AbstractMessageListenerContainer.class),
				"rq");
		assertThat(template)
				.extracting("replyAddress")
				.isEqualTo("rq");
	}

	@Test
	public void limitedChannelsAreReleasedOnTimeout() {
		CachingConnectionFactory connectionFactory = new CachingConnectionFactory("localhost");
		connectionFactory.setChannelCacheSize(1);
		connectionFactory.setChannelCheckoutTimeout(500L);
		RabbitTemplate rabbitTemplate = new RabbitTemplate(connectionFactory);
		AsyncRabbitTemplate asyncRabbitTemplate = new AsyncRabbitTemplate(rabbitTemplate);
		asyncRabbitTemplate.setReceiveTimeout(500L);
		asyncRabbitTemplate.start();

		RabbitConverterFuture<String> replyFuture1 = asyncRabbitTemplate.convertSendAndReceive("noReply1");
		RabbitConverterFuture<String> replyFuture2 = asyncRabbitTemplate.convertSendAndReceive("noReply2");

		assertThatExceptionOfType(ExecutionException.class)
				.isThrownBy(() -> replyFuture1.get(10, TimeUnit.SECONDS))
				.withCauseInstanceOf(AmqpReplyTimeoutException.class);

		assertThatExceptionOfType(ExecutionException.class)
				.isThrownBy(() -> replyFuture2.get(10, TimeUnit.SECONDS))
				.withCauseInstanceOf(AmqpReplyTimeoutException.class);

		asyncRabbitTemplate.stop();
		connectionFactory.destroy();
	}

	static void checkConverterResult(CompletableFuture<String> future, String expected) {
		assertThat(future)
				.succeedsWithin(Duration.ofSeconds(10))
				.isEqualTo(expected);
	}

	static Message checkMessageResult(CompletableFuture<Message> future, String expected) throws InterruptedException {
		final CountDownLatch cdl = new CountDownLatch(1);
		final AtomicReference<Message> resultRef = new AtomicReference<>();
		future.whenComplete((result, ex) -> {
			resultRef.set(result);
			cdl.countDown();
		});
		assertThat(cdl.await(10, TimeUnit.SECONDS)).isTrue();
		Message message = resultRef.get();
		assertThat(new String(message.getBody())).isEqualTo(expected);
		await().untilAsserted(() ->
				assertThat(TestUtils.<Future<?>>getPropertyValue(future, "timeoutTask").isCancelled()).isTrue());
		return message;
	}

	public static class TheCallback implements BiConsumer<String, Throwable> {

		private final CountDownLatch latch = new CountDownLatch(1);

		private volatile String result;

		private volatile Throwable ex;

		@Override
		public void accept(String result, Throwable ex) {
			this.result = result;
			this.ex = ex;
			latch.countDown();
		}

	}

	@Configuration
	public static class Config {

		@Bean
		public AtomicReference<CountDownLatch> latch() {
			return new AtomicReference<>();
		}

		@Bean
		public ConnectionFactory connectionFactory() {
			CachingConnectionFactory connectionFactory = new CachingConnectionFactory("localhost");
			connectionFactory.setPublisherConfirmType(ConfirmType.CORRELATED);
			connectionFactory.setPublisherReturns(true);
			return connectionFactory;
		}

		@Bean
		public Queue requests() {
			return new AnonymousQueue();
		}

		@Bean
		public Queue replies() {
			return new AnonymousQueue();
		}

		@Bean
		public RabbitAdmin admin(ConnectionFactory connectionFactory) {
			return new RabbitAdmin(connectionFactory);
		}

		@Bean
		public GZipPostProcessor gZipPostProcessor() {
			GZipPostProcessor gZipPostProcessor = new GZipPostProcessor();
			gZipPostProcessor.setCopyProperties(true);
			return gZipPostProcessor;
		}

		@Bean
		public RabbitTemplate template(ConnectionFactory connectionFactory) {
			RabbitTemplate rabbitTemplate = new RabbitTemplate(connectionFactory);
			rabbitTemplate.setRoutingKey(requests().getName());
			rabbitTemplate.addBeforePublishPostProcessors(gZipPostProcessor());
			rabbitTemplate.addAfterReceivePostProcessors(new GUnzipPostProcessor());
			return rabbitTemplate;
		}

		@Bean
		public RabbitTemplate templateForDirect(ConnectionFactory connectionFactory) {
			RabbitTemplate rabbitTemplate = new RabbitTemplate(connectionFactory);
			rabbitTemplate.setRoutingKey(requests().getName());
			rabbitTemplate.addBeforePublishPostProcessors(gZipPostProcessor());
			rabbitTemplate.addAfterReceivePostProcessors(new GUnzipPostProcessor());
			return rabbitTemplate;
		}

		@Bean
		@Primary
		public SimpleMessageListenerContainer replyContainer(ConnectionFactory connectionFactory) {
			SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(connectionFactory);
			container.setReceiveTimeout(10);
			container.setAfterReceivePostProcessors(new GUnzipPostProcessor());
			container.setQueueNames(replies().getName());
			return container;
		}

		@Bean
		public AsyncRabbitTemplate asyncTemplate(@Qualifier("template") RabbitTemplate template,
				SimpleMessageListenerContainer container) {

			return new AsyncRabbitTemplate(template, container);
		}

		@Bean
		public AsyncRabbitTemplate asyncDirectTemplate(
				@Qualifier("templateForDirect") RabbitTemplate templateForDirect) {

			return new AsyncRabbitTemplate(templateForDirect);
		}

		@Bean
		public SimpleMessageListenerContainer remoteContainer(ConnectionFactory connectionFactory) {
			SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(connectionFactory);
			container.setReceiveTimeout(10);
			container.setQueueNames(requests().getName());
			container.setAfterReceivePostProcessors(new GUnzipPostProcessor());
			MessageListenerAdapter messageListener =
					new MessageListenerAdapter((ReplyingMessageListener<String, String>)
							message -> {
								CountDownLatch countDownLatch = latch().get();
								if (countDownLatch != null) {
									try {
										countDownLatch.await(10, TimeUnit.SECONDS);
									}
									catch (InterruptedException e) {
										Thread.currentThread().interrupt();
									}
								}
								if ("sleep".equals(message)) {
									try {
										Thread.sleep(500); // time for confirm to be delivered, or timeout to occur
									}
									catch (InterruptedException e) {
										Thread.currentThread().interrupt();
									}
								}
								else if ("noReply".equals(message)) {
									return null;
								}
								return message.toUpperCase();
							});

			messageListener.setBeforeSendReplyPostProcessors(gZipPostProcessor());
			container.setMessageListener(messageListener);
			return container;
		}

	}

}
