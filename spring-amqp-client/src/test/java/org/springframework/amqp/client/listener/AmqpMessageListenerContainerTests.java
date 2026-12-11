/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.client.listener;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.apache.qpid.protonj2.client.Delivery;
import org.apache.qpid.protonj2.client.ReconnectOptions;
import org.apache.qpid.protonj2.client.exceptions.ClientException;
import org.apache.qpid.protonj2.engine.impl.ProtonReceiver;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.client.AmqpClient;
import org.springframework.amqp.client.AmqpConnectionFactory;
import org.springframework.amqp.client.SingleAmqpConnectionFactory;
import org.springframework.amqp.client.config.EnableAmqp;
import org.springframework.amqp.core.AmqpAcknowledgment;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.junit.AbstractTestContainerTests;
import org.springframework.amqp.utils.test.TestUtils;
import org.springframework.aop.interceptor.DebugInterceptor;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.util.MultiValueMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatException;

/**
 * @author Artem Bilan
 * @author WooSeung Kim
 *
 * @since 4.1
 */
@SpringJUnitConfig
@DirtiesContext
public class AmqpMessageListenerContainerTests extends AbstractTestContainerTests {

	static final String TEST_QUEUE1 = "/queues/test_queue1";

	static final String TEST_QUEUE2 = "/queues/test_queue2";

	static final String TEST_QUEUE_FOR_NATIVE_PROTON = "/queues/test_queue_for_native_proton";

	static final String TEST_QUEUE_FOR_ERRORS = "/queues/test_queue_for_errors";

	static final String TEST_QUEUE_FOR_REJECT = "/queues/test_queue_for_reject";

	static final String TEST_QUEUE_FOR_RESTART = "/queues/test_queue_for_restart";

	static final String TEST_QUEUE_FOR_START = "/queues/test_queue_for_start";

	static final String TEST_QUEUE_MISSING_ON_START = "/queues/test_queue_missing_on_start";

	static final String[] QUEUE_NAMES = {
			TEST_QUEUE1,
			TEST_QUEUE2
	};

	@BeforeAll
	static void initQueues() throws IOException, InterruptedException {
		String[] allQueueNames = {
				TEST_QUEUE1,
				TEST_QUEUE2,
				TEST_QUEUE_FOR_NATIVE_PROTON,
				TEST_QUEUE_FOR_ERRORS,
				TEST_QUEUE_FOR_REJECT,
				TEST_QUEUE_FOR_RESTART,
				TEST_QUEUE_FOR_START
		};
		for (String queue : allQueueNames) {
			RABBITMQ.execInContainer("rabbitmqadmin", "queues", "declare", "--name", queue.replaceFirst("/queues/", ""));
		}
	}

	@Autowired
	AmqpClient amqpClient;

	@Autowired
	AmqpMessageListenerContainer amqpMessageListenerContainer;

	@Autowired
	TestConfig testConfig;

	@Autowired
	AmqpConnectionFactory connectionFactory;

	@Test
	void messagesConsumedFromAllQueues() throws InterruptedException {
		assertThat(AopUtils.isAopProxy(amqpMessageListenerContainer.getMessageListener())).isTrue();

		Map<String, String> dataToQueue =
				Map.of(
						"test_data1", TEST_QUEUE1,
						"test_data2", TEST_QUEUE2,
						"test_data3", TEST_QUEUE1,
						"test_data4", TEST_QUEUE2);

		for (Map.Entry<String, String> entry : dataToQueue.entrySet()) {
			assertThat(this.amqpClient.to(entry.getValue()).body(entry.getKey()).send())
					.succeedsWithin(Duration.ofSeconds(10));
		}

		for (int i = 0; i < 4; i++) {
			Message message = this.testConfig.receivedMessages.poll(10, TimeUnit.SECONDS);
			assertThat(message)
					.isNotNull()
					.satisfies(m ->
							assertThat(dataToQueue)
									.containsEntry(new String(m.getBody()),
											m.getMessageProperties().getReceivedRoutingKey()));
			message.getMessageProperties().getAmqpAcknowledgment().acknowledge();
		}
		Message noMessage = this.testConfig.receivedMessages.poll(1, TimeUnit.SECONDS);
		assertThat(noMessage).isNull();
	}

	@Test
	void pauseAndResumeContainer() throws InterruptedException {
		MultiValueMap<String, ?> queueToConsumers =
				TestUtils.getPropertyValue(this.amqpMessageListenerContainer, "queueToConsumers");

		Object amqpConsumer = queueToConsumers.getFirst(TEST_QUEUE1);
		ProtonReceiver protonReceiver = TestUtils.getPropertyValue(amqpConsumer, "protonReceiver");

		assertThat(protonReceiver.getCredit()).isEqualTo(100);

		this.amqpMessageListenerContainer.pause();

		assertThat(protonReceiver.getCredit()).isEqualTo(0);

		assertThat(this.amqpClient.to(TEST_QUEUE1).body("after resume").send())
				.succeedsWithin(Duration.ofSeconds(10));

		Message message = this.testConfig.receivedMessages.poll(1, TimeUnit.SECONDS);
		assertThat(message).isNull();

		this.amqpMessageListenerContainer.resume();

		message = this.testConfig.receivedMessages.poll(1, TimeUnit.SECONDS);
		assertThat(message)
				.extracting(Message::getBody)
				.isEqualTo("after resume".getBytes());

		assertThat(protonReceiver.getCredit()).isBetween(0, 100);
	}

	@Test
	void protonDeliveryIsProcessedProperly() throws InterruptedException, ClientException {
		this.amqpClient.send(org.apache.qpid.protonj2.client.Message.create("test1").to(TEST_QUEUE_FOR_NATIVE_PROTON));
		this.amqpClient.send(org.apache.qpid.protonj2.client.Message.create("test2").to(TEST_QUEUE_FOR_NATIVE_PROTON));

		Delivery delivery = this.testConfig.receivedDeliveries.poll(10, TimeUnit.SECONDS);
		assertThat(delivery).isNotNull();
		assertThat(delivery.message().body()).isEqualTo("test1");
		delivery.accept();
		delivery.receiver().addCredit(1);

		delivery = this.testConfig.receivedDeliveries.poll(10, TimeUnit.SECONDS);
		assertThat(delivery).isNotNull();
		assertThat(delivery.message().body()).isEqualTo("test2");
		// No need to accept and replenish credits since we are done with the test.
	}

	@Test
	void creditIsReplenishedAfterListenerException() throws InterruptedException {
		for (int i = 0; i < 5; i++) {
			assertThat(this.amqpClient.to(TEST_QUEUE_FOR_ERRORS).body("fail" + i).send())
					.succeedsWithin(Duration.ofSeconds(10));
		}
		assertThat(this.amqpClient.to(TEST_QUEUE_FOR_ERRORS).body("success").send())
				.succeedsWithin(Duration.ofSeconds(10));

		Message message = this.testConfig.errorTestSuccesses.poll(10, TimeUnit.SECONDS);
		assertThat(message)
				.extracting(Message::getBody)
				.isEqualTo("success".getBytes());
	}

	@Test
	void messageIsRejectedWithManualAcknowledgment() throws InterruptedException {
		assertThat(this.amqpClient.to(TEST_QUEUE_FOR_REJECT).body("reject").send())
				.succeedsWithin(Duration.ofSeconds(10));

		Message message = this.testConfig.rejectedMessages.poll(10, TimeUnit.SECONDS);
		assertThat(message)
				.extracting(Message::getBody)
				.isEqualTo("reject".getBytes());
	}

	@Test
	void containerCanBeRestartedRightAfterStop() throws InterruptedException {
		BlockingQueue<Message> received = new LinkedBlockingQueue<>();
		var container = new AmqpMessageListenerContainer(this.connectionFactory);
		container.setQueueNames(TEST_QUEUE_FOR_RESTART);
		container.setupMessageListener(received::add);
		container.afterPropertiesSet();
		container.start();

		container.stop();
		container.start();

		try {
			assertThat(this.amqpClient.to(TEST_QUEUE_FOR_RESTART).body("after restart").send())
					.succeedsWithin(Duration.ofSeconds(10));

			Message message = received.poll(10, TimeUnit.SECONDS);
			assertThat(message)
					.extracting(Message::getBody)
					.isEqualTo("after restart".getBytes());
			assertThat(container.isRunning()).isTrue();
		}
		finally {
			container.stop();
		}
	}

	@Test
	void startFailureForMissingQueueCanBeRetried() throws IOException, InterruptedException {
		BlockingQueue<Message> received = new LinkedBlockingQueue<>();
		var container = new AmqpMessageListenerContainer(this.connectionFactory);
		container.setQueueNames(TEST_QUEUE_FOR_START, TEST_QUEUE_MISSING_ON_START);
		container.setupMessageListener(received::add);
		container.afterPropertiesSet();
		try {
			assertThatException().isThrownBy(container::start);
			assertThat(container.isRunning()).isFalse();

			assertThat(this.amqpClient.to(TEST_QUEUE_FOR_START).body("after failed start").send())
					.succeedsWithin(Duration.ofSeconds(10));
			assertThat(received.poll(1, TimeUnit.SECONDS)).isNull();

			RABBITMQ.execInContainer("rabbitmqadmin", "queues", "declare", "--name",
					TEST_QUEUE_MISSING_ON_START.replaceFirst("/queues/", ""));
			container.start();

			assertThat(container.isRunning()).isTrue();
			assertThat(this.amqpClient.to(TEST_QUEUE_MISSING_ON_START).body("after retried start").send())
					.succeedsWithin(Duration.ofSeconds(10));
			Message first = received.poll(10, TimeUnit.SECONDS);
			Message second = received.poll(10, TimeUnit.SECONDS);
			assertThat(first).isNotNull();
			assertThat(second).isNotNull();
			assertThat(List.of(new String(first.getBody()), new String(second.getBody())))
					.containsExactlyInAnyOrder("after failed start", "after retried start");
		}
		finally {
			container.stop();
		}
	}

	@Configuration(proxyBeanMethods = false)
	@EnableAmqp
	static class TestConfig {

		BlockingQueue<Message> receivedMessages = new LinkedBlockingQueue<>();

		BlockingQueue<Delivery> receivedDeliveries = new LinkedBlockingQueue<>();

		BlockingQueue<Message> errorTestSuccesses = new LinkedBlockingQueue<>();

		BlockingQueue<Message> rejectedMessages = new LinkedBlockingQueue<>();

		@Bean
		AmqpConnectionFactory amqpConnectionFactory() {
			return new SingleAmqpConnectionFactory()
					.setPort(amqpPort())
					.setReconnectOptions(new ReconnectOptions().reconnectEnabled(true));
		}

		@Bean
		AmqpClient amqpClient(AmqpConnectionFactory connectionFactory) {
			return AmqpClient.create(connectionFactory);
		}

		@Bean
		AmqpMessageListenerContainer amqpMessageListenerContainer(AmqpConnectionFactory connectionFactory) {
			var amqpMessageListenerContainer = new AmqpMessageListenerContainer(connectionFactory);
			amqpMessageListenerContainer.setQueueNames(QUEUE_NAMES);
			amqpMessageListenerContainer.setConsumersPerQueue(3);
			amqpMessageListenerContainer.setAutoAccept(false);
			amqpMessageListenerContainer.setReceiveTimeout(Duration.ofMillis(100));
			amqpMessageListenerContainer.setAdviceChain(new DebugInterceptor());
			amqpMessageListenerContainer.setupMessageListener(this.receivedMessages::add);
			return amqpMessageListenerContainer;
		}

		@Bean
		AmqpMessageListenerContainer protonDeliveryListenerContainer(AmqpConnectionFactory connectionFactory) {
			var amqpMessageListenerContainer = new AmqpMessageListenerContainer(connectionFactory);
			amqpMessageListenerContainer.setQueueNames(TEST_QUEUE_FOR_NATIVE_PROTON);
			amqpMessageListenerContainer.setAutoAccept(false);
			amqpMessageListenerContainer.setupMessageListener((ProtonDeliveryListener) this.receivedDeliveries::add);
			return amqpMessageListenerContainer;
		}

		@Bean
		AmqpMessageListenerContainer errorTestListenerContainer(AmqpConnectionFactory connectionFactory) {
			var amqpMessageListenerContainer = new AmqpMessageListenerContainer(connectionFactory);
			amqpMessageListenerContainer.setQueueNames(TEST_QUEUE_FOR_ERRORS);
			amqpMessageListenerContainer.setInitialCredits(3);
			amqpMessageListenerContainer.setErrorHandler(throwable -> {
			});
			amqpMessageListenerContainer.setupMessageListener((Message message) -> {
				String body = new String(message.getBody());
				if (body.startsWith("fail")) {
					throw new IllegalStateException("Simulated listener failure for: " + body);
				}
				this.errorTestSuccesses.add(message);
			});
			return amqpMessageListenerContainer;
		}

		@Bean
		AmqpMessageListenerContainer rejectTestListenerContainer(AmqpConnectionFactory connectionFactory) {
			var amqpMessageListenerContainer = new AmqpMessageListenerContainer(connectionFactory);
			amqpMessageListenerContainer.setQueueNames(TEST_QUEUE_FOR_REJECT);
			amqpMessageListenerContainer.setAutoAccept(false);
			amqpMessageListenerContainer.setupMessageListener((Message message) -> {
				// Reached only if the reject does not fail
				message.getMessageProperties().getAmqpAcknowledgment().acknowledge(AmqpAcknowledgment.Status.REJECT);
				this.rejectedMessages.add(message);
			});
			return amqpMessageListenerContainer;
		}

	}

}
