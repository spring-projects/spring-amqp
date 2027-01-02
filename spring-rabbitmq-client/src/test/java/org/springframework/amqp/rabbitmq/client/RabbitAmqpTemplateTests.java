/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbitmq.client;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import com.rabbitmq.client.amqp.Publisher;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.AmqpIllegalStateException;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.QueueBuilder.Overflow;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.core.ReceiveAndReplyMessageCallback;
import org.springframework.amqp.rabbit.core.AmqpNackReceivedException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.util.MimeTypeUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.awaitility.Awaitility.await;

/**
 * @author Artem Bilan
 * @author Jan Mohr
 * @author Sharang Gupta
 * @author WooSeung Kim
 * @author Ngoc Nhan
 *
 * @since 4.0
 */
@ContextConfiguration
public class RabbitAmqpTemplateTests extends RabbitAmqpTestBase {

	RabbitAmqpTemplate rabbitAmqpTemplate;

	@BeforeEach
	void setUp() {
		this.rabbitAmqpTemplate = new RabbitAmqpTemplate(this.connectionFactory);
	}

	@AfterEach
	void tearDown() {
		this.rabbitAmqpTemplate.destroy();
	}

	@Test
	void illegalStateOnNoDefaults() {
		assertThatIllegalStateException()
				.isThrownBy(() -> this.template.send(new Message(new byte[0])))
				.withMessage(
						"For send with defaults, an 'exchange' (and optional 'routingKey') or 'queue' must be provided");

		assertThatIllegalStateException()
				.isThrownBy(() -> this.template.convertAndSend(new byte[0]))
				.withMessage(
						"For send with defaults, an 'exchange' (and optional 'routingKey') or 'queue' must be provided");
	}

	@Test
	void defaultExchangeAndRoutingKey() {
		this.rabbitAmqpTemplate.setExchange("e1");
		this.rabbitAmqpTemplate.setRoutingKey("k1");

		assertThat(this.rabbitAmqpTemplate.convertAndSend("test1"))
				.succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.rabbitAmqpTemplate.receiveAndConvert("q1"))
				.succeedsWithin(Duration.ofSeconds(20))
				.isEqualTo("test1");
	}

	@Test
	void defaultQueues() {
		this.rabbitAmqpTemplate.setQueue("q1");
		this.rabbitAmqpTemplate.setReceiveQueue("q1");

		assertThat(this.rabbitAmqpTemplate.convertAndSend("test2"))
				.succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.rabbitAmqpTemplate.receiveAndConvert())
				.succeedsWithin(Duration.ofSeconds(20))
				.isEqualTo("test2");
	}

	@Test
	void defaultExchangeAndRoutingKeyWithPostProcessor() {
		this.rabbitAmqpTemplate.setExchange("e1");
		this.rabbitAmqpTemplate.setRoutingKey("k1");

		assertThat(this.rabbitAmqpTemplate.convertAndSend("test3",
				(message) -> {
					message.getMessageProperties().setHeader("processed", "yes");
					return message;
				}))
				.succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.rabbitAmqpTemplate.receive("q1"))
				.succeedsWithin(Duration.ofSeconds(20))
				.satisfies((received) -> {
					assertThat(received.getBody()).isEqualTo("test3".getBytes(StandardCharsets.UTF_8));
					assertThat(received.getMessageProperties().<String>getHeader("processed")).isEqualTo("yes");
				});
	}

	@Test
	void defaultRoutingKeyWithExplicitExchangeAndPostProcessor() {
		this.rabbitAmqpTemplate.setRoutingKey("k1");

		assertThat(this.rabbitAmqpTemplate.convertAndSend("e1", null, "test4", (message) -> message))
				.succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.rabbitAmqpTemplate.receiveAndConvert("q1"))
				.succeedsWithin(Duration.ofSeconds(20))
				.isEqualTo("test4");
	}

	@Test
	void verifyRpc() {
		String testRequest = "rpc-request";
		String testReply = "rpc-reply";

		CompletableFuture<Object> rpcClientResult = this.template.convertSendAndReceive("e1", "k1", testRequest);

		AtomicReference<String> receivedRequest = new AtomicReference<>();
		CompletableFuture<Boolean> rpcServerResult =
				this.rabbitAmqpTemplate.<String, String>receiveAndReply("q1",
						payload -> {
							receivedRequest.set(payload);
							return testReply;
						});

		assertThat(rpcServerResult).succeedsWithin(Duration.ofSeconds(20)).isEqualTo(true);
		assertThat(rpcClientResult).succeedsWithin(Duration.ofSeconds(20)).isEqualTo(testReply);
		assertThat(receivedRequest.get()).isEqualTo(testRequest);

		this.template.send("q1",
				MessageBuilder.withBody("non-rpc-request".getBytes(StandardCharsets.UTF_8))
						.setMessageId(UUID.randomUUID().toString())
						.setContentType(MimeTypeUtils.TEXT_PLAIN_VALUE)
						.build());

		rpcServerResult = this.rabbitAmqpTemplate.<String, String>receiveAndReply("q1", payload -> "reply-attempt");

		assertThat(rpcServerResult).failsWithin(Duration.ofSeconds(20))
				.withThrowableOfType(ExecutionException.class)
				.withCauseInstanceOf(AmqpIllegalStateException.class)
				.withRootCauseInstanceOf(IllegalArgumentException.class)
				.withMessageContaining("Failed to process RPC request: (Body:'non-rpc-request'")
				.withStackTraceContaining("The 'reply-to' property has to be set on request. Used for reply publishing.");

		rpcClientResult = this.template.convertSendAndReceive("q1", testRequest);
		rpcServerResult = this.rabbitAmqpTemplate.<String, String>receiveAndReply("q1", payload -> null);

		assertThat(rpcServerResult).succeedsWithin(Duration.ofSeconds(20)).isEqualTo(false);
		assertThat(rpcClientResult).failsWithin(Duration.ofSeconds(2))
				.withThrowableThat()
				.isInstanceOf(TimeoutException.class);

		this.template.convertSendAndReceive("q1", new byte[0]);

		rpcServerResult = this.rabbitAmqpTemplate.<String, String>receiveAndReply("q1", payload -> payload);
		assertThat(rpcServerResult).failsWithin(Duration.ofSeconds(20))
				.withThrowableOfType(ExecutionException.class)
				.withCauseInstanceOf(AmqpIllegalStateException.class)
				.withRootCauseInstanceOf(ClassCastException.class)
				.withMessageContaining("Failed to process RPC request: (Body:'[B")
				.withStackTraceContaining("class [B cannot be cast to class java.lang.String");

		assertThat(this.template.receiveAndConvert("dlq1")).succeedsWithin(20, TimeUnit.SECONDS)
				.isEqualTo("non-rpc-request");

		assertThat(this.template.receiveAndConvert("dlq1")).succeedsWithin(20, TimeUnit.SECONDS)
				.isEqualTo(new byte[0]);
	}

	@Test
	void sendWithReplyToPropertyRespectsRequestedDestination() {
		Message message =
				MessageBuilder.withBody("with-reply-to".getBytes(StandardCharsets.UTF_8))
						.setContentType(MimeTypeUtils.TEXT_PLAIN_VALUE)
						.setReplyTo("/queues/q3")
						.build();

		assertThat(this.template.send("q2", message)).succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.template.receive("q2"))
				.succeedsWithin(Duration.ofSeconds(20))
				.satisfies((received) -> {
					assertThat(received.getBody()).isEqualTo("with-reply-to".getBytes(StandardCharsets.UTF_8));
					assertThat(received.getMessageProperties().getReplyTo()).isEqualTo("/queues/q3");
				});
	}

	@Test
	void priorityAndDeliveryModeAreMappedBothWays() {
		Message message =
				MessageBuilder.withBody("non-persistent".getBytes(StandardCharsets.UTF_8))
						.setPriority(7)
						.setDeliveryMode(MessageDeliveryMode.NON_PERSISTENT)
						.build();

		assertThat(this.template.send("q2", message)).succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.template.receive("q2"))
				.succeedsWithin(Duration.ofSeconds(20))
				.satisfies((received) -> {
					assertThat(received.getMessageProperties().getPriority()).isEqualTo(7);
					assertThat(received.getMessageProperties().getDeliveryMode())
							.isEqualTo(MessageDeliveryMode.NON_PERSISTENT);
				});
	}

	@Test
	void dateHeaderIsMappedToTimestampProperty() {
		Date sentAt = new Date(1_700_000_000_000L);
		Message message =
				MessageBuilder.withBody("with-date-header".getBytes(StandardCharsets.UTF_8))
						.setHeader("sentAt", sentAt)
						.build();

		assertThat(this.template.send("q2", message)).succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.template.receive("q2"))
				.succeedsWithin(Duration.ofSeconds(20))
				.satisfies((received) ->
						assertThat(received.getMessageProperties().<Object>getHeader("sentAt"))
								.isEqualTo(sentAt.getTime()));
	}

	@Test
	void scheduledMessageIsDeliveredAtItsDeliveryTime() {
		String brokerVersion = this.connectionFactory.getConnection().connectionInfo().brokerVersion();
		String[] version = brokerVersion.split("\\.", 3);
		int major = Integer.parseInt(version[0]);
		int minor = Integer.parseInt(version[1]);
		Assumptions.assumeTrue(major > 4 || (major == 4 && minor >= 4),
				"Delayed delivery requires RabbitMQ 4.4 or later");

		String queue = "scheduled-delivery";
		long deliveryTime = System.currentTimeMillis() + 3000;
		assertThat(this.template.convertAndSend(queue, "scheduled", (message) -> {
			message.getMessageProperties().setDeliveryTime(deliveryTime);
			return message;
		})).succeedsWithin(Duration.ofSeconds(20));
		assertThat(this.template.convertAndSend(queue, "immediate")).succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.template.receiveAndConvert(queue))
				.succeedsWithin(Duration.ofSeconds(20))
				.isEqualTo("immediate");
		assertThat(this.template.receive(queue).thenApply((received) -> {
			assertThat(System.currentTimeMillis()).isGreaterThanOrEqualTo(deliveryTime - 500);
			return received;
		})).succeedsWithin(Duration.ofSeconds(20)).satisfies((received) -> {
			assertThat(received.getBody()).isEqualTo("scheduled".getBytes(StandardCharsets.UTF_8));
			assertThat(received.getMessageProperties().getDeliveryTimeEpochMillis()).isEqualTo(deliveryTime);
		});
	}

	@Test
	void expiredMessageIsNotDelivered() {
		Message expiring =
				MessageBuilder.withBody("expiring".getBytes(StandardCharsets.UTF_8))
						.setExpiration("1")
						.build();
		Message regular =
				MessageBuilder.withBody("regular".getBytes(StandardCharsets.UTF_8))
						.build();

		String queue = "expiring.messages";

		assertThat(this.template.send(queue, expiring)).succeedsWithin(Duration.ofSeconds(20));

		await().untilAsserted(() ->
				assertThat(this.admin.getQueueInfo(queue))
						.extracting(QueueInformation::getMessageCount)
						.isEqualTo(0L));

		assertThat(this.template.send(queue, regular)).succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.template.receive(queue))
				.succeedsWithin(Duration.ofSeconds(20))
				.satisfies((received) -> {
					assertThat(received.getBody()).isEqualTo("regular".getBytes(StandardCharsets.UTF_8));
					assertThat(received.getMessageProperties().getExpiration()).isNull();
				});
	}

	@Test
	void expirationIsMappedBothWays() {
		Message message =
				MessageBuilder.withBody("with-expiration".getBytes(StandardCharsets.UTF_8))
						.setExpiration("60000")
						.build();

		assertThat(this.template.send("q2", message)).succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.template.receive("q2"))
				.succeedsWithin(Duration.ofSeconds(20))
				.satisfies((received) ->
						assertThat(received.getMessageProperties().getExpiration()).isEqualTo("60000"));
	}

	@Test
	void nonStringMessageIdAndCorrelationIdAreMappedAsStrings() {
		UUID messageId = UUID.randomUUID();
		CompletableFuture<Publisher.Status> publishResult = new CompletableFuture<>();
		try (Publisher publisher = this.connectionFactory.getConnection().publisherBuilder().queue("q2").build()) {
			publisher.publish(
					publisher.message("with-uuid-message-id".getBytes(StandardCharsets.UTF_8))
							.messageId(messageId)
							.correlationId(42L),
					(context) -> publishResult.complete(context.status()));

			assertThat(publishResult).succeedsWithin(Duration.ofSeconds(20)).isEqualTo(Publisher.Status.ACCEPTED);
		}

		assertThat(this.template.receive("q2"))
				.succeedsWithin(Duration.ofSeconds(20))
				.satisfies((received) -> {
					assertThat(received.getMessageProperties().getMessageId()).isEqualTo(messageId.toString());
					assertThat(received.getMessageProperties().getCorrelationId()).isEqualTo("42");
				});
	}

	@Test
	void receivedExchangeAndRoutingKeyAreMapped() {
		assertThat(this.template.convertAndSend("e1", "k1", "routed")).succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.template.receive("q1"))
				.succeedsWithin(Duration.ofSeconds(20))
				.satisfies((received) -> {
					assertThat(received.getMessageProperties().getReceivedExchange()).isEqualTo("e1");
					assertThat(received.getMessageProperties().getReceivedRoutingKey()).isEqualTo("k1");
				});
	}

	@Test
	void consumerIsClosedWhenReceiveIsCancelled() {
		String queue = "cancelled.receive";
		this.rabbitAmqpTemplate.setCompletionTimeout(Duration.ofSeconds(1));

		assertThat(this.rabbitAmqpTemplate.receive(queue).cancel(false)).isTrue();

		await().untilAsserted(() ->
				assertThat(this.admin.getQueueInfo(queue))
						.extracting(QueueInformation::getConsumerCount)
						.isEqualTo(0));
	}

	@Test
	void requesterIsClosedWhenSendAndReceiveIsCancelled() {
		String replyQueue = "cancelled.reply";
		Message request =
				MessageBuilder.withBody("request".getBytes(StandardCharsets.UTF_8))
						.setReplyTo(replyQueue)
						.build();
		this.rabbitAmqpTemplate.setCompletionTimeout(Duration.ofSeconds(1));

		assertThat(this.rabbitAmqpTemplate.sendAndReceive("cancelled.request", request).cancel(false)).isTrue();

		await().untilAsserted(() ->
				assertThat(this.admin.getQueueInfo(replyQueue))
						.extracting(QueueInformation::getConsumerCount)
						.isEqualTo(0));
	}

	@Test
	void consumerIsClosedWhenReceiveAndReplyIsCancelledDuringProcessing() {
		String queue = "cancelled.rpc";
		this.rabbitAmqpTemplate.setCompletionTimeout(Duration.ofSeconds(5));
		AtomicReference<CompletableFuture<Boolean>> rpcServerResult = new AtomicReference<>();
		rpcServerResult.set(
				this.rabbitAmqpTemplate.<String, String>receiveAndReply(queue,
						payload -> {
							rpcServerResult.get().cancel(false);
							return "reply";
						}));

		assertThat(this.template.convertSendAndReceive(queue, "request"))
				.succeedsWithin(Duration.ofSeconds(10))
				.isEqualTo("reply");
		assertThat(rpcServerResult.get()).isCancelled();

		await().untilAsserted(() ->
				assertThat(this.admin.getQueueInfo(queue))
						.satisfies((queueInfo) -> {
							assertThat(queueInfo.getConsumerCount()).isEqualTo(0);
							assertThat(queueInfo.getMessageCount()).isEqualTo(0);
						}));
	}

	@Test
	void rejectedPublishPreservesFailureCause() {
		Message acceptedMessage = new Message("accepted".getBytes(StandardCharsets.UTF_8));
		Message rejectedMessage = new Message("rejected".getBytes(StandardCharsets.UTF_8));

		assertThat(this.rabbitAmqpTemplate.send("reject-publish", acceptedMessage))
				.succeedsWithin(Duration.ofSeconds(20));

		assertThat(this.rabbitAmqpTemplate.send("reject-publish", rejectedMessage))
				.failsWithin(Duration.ofSeconds(20))
				.withThrowableThat()
				.isInstanceOfSatisfying(ExecutionException.class, (exception) ->
						assertThat(exception.getCause())
								.isInstanceOfSatisfying(AmqpNackReceivedException.class, (nack) -> {
									assertThat(nack.getFailedMessage()).isSameAs(rejectedMessage);
									assertThat(nack.getCause()).isNotNull();
								}));
	}

	@Test
	void requesterIsClosedWhenRequestCannotBeConverted() {
		String replyQueue = "rpc.reply";
		this.admin.declareQueue(new Queue(replyQueue));
		Message request =
				MessageBuilder.withBody("request".getBytes(StandardCharsets.UTF_8))
						.setExpiration("not-a-number")
						.setReplyTo(replyQueue)
						.build();

		assertThatExceptionOfType(NumberFormatException.class)
				.isThrownBy(() -> this.template.sendAndReceive("q2", request));

		await().untilAsserted(() ->
				assertThat(this.admin.getQueueInfo(replyQueue))
						.extracting(QueueInformation::getConsumerCount)
						.isEqualTo(0));
	}

	@Test
	void verifyRequestAndReplyMessageProperties() {

		String replyQueue = "rpc.reply";
		this.admin.declareQueue(new Queue(replyQueue));

		Message request = MessageBuilder.withBody("request".getBytes(StandardCharsets.UTF_8))
				.setMessageId(UUID.randomUUID().toString())
				.setReplyTo("rpc.reply")
				.build();

		AtomicReference<Message> serverRequest = new AtomicReference<>();

		CompletableFuture<Message> rpcClientResult = this.template.sendAndReceive("e1", "k1", request);
		CompletableFuture<Boolean> rpcServerResult = this.rabbitAmqpTemplate.receiveAndReply(
				"q1",
				(ReceiveAndReplyMessageCallback) message -> {
					serverRequest.set(message);
					return message;
				});

		assertThat(rpcServerResult).succeedsWithin(Duration.ofSeconds(20))
				.isEqualTo(true);

		MessageProperties requestProperties = serverRequest.get().getMessageProperties();
		assertThat(requestProperties.getReceivedExchange()).isEqualTo("e1");
		assertThat(requestProperties.getReceivedRoutingKey()).isEqualTo("k1");
		assertThat(requestProperties.getConsumerQueue()).isEqualTo("q1");
		assertThat(requestProperties.getReplyTo()).isEqualTo("/queues/rpc.reply");

		assertThat(rpcClientResult)
				.succeedsWithin(Duration.ofSeconds(20))
				.satisfies((received) -> {

					MessageProperties properties = received.getMessageProperties();
					assertThat(properties.getReceivedExchange()).isEqualTo("");
					assertThat(properties.getReceivedRoutingKey()).isEqualTo("rpc.reply");
					assertThat(properties.getConsumerQueue()).isEqualTo("rpc.reply");
					assertThat(properties.getReplyTo()).isEqualTo("/queues/rpc.reply");
				});
	}

	@Configuration
	static class Config {

		@Bean
		DirectExchange e1() {
			return new DirectExchange("e1");
		}

		@Bean
		Declarables cancelledOperationQueues() {
			return new Declarables(
					new Queue("cancelled.receive"),
					new Queue("cancelled.rpc"),
					new Queue("cancelled.request"),
					new Queue("cancelled.reply"));
		}

		@Bean
		Queue q2() {
			return new Queue("q2");
		}

		@Bean
		Queue expiringMessagesQueue() {
			return new Queue("expiring.messages");
		}

		@Bean
		Queue q3() {
			return new Queue("q3");
		}

		@Bean
		Queue q1() {
			return QueueBuilder.durable("q1").deadLetterExchange("dlx1").build();
		}

		@Bean
		Queue scheduledDeliveryQueue() {
			return QueueBuilder.durable("scheduled-delivery").quorum().build();
		}

		@Bean
		Queue rejectedPublishQueue() {
			return QueueBuilder.durable("reject-publish")
					.maxLength(1L)
					.overflow(Overflow.rejectPublish)
					.build();
		}

		@Bean
		Binding b1() {
			return BindingBuilder.bind(q1()).to(e1()).with("k1");
		}

	}

}
