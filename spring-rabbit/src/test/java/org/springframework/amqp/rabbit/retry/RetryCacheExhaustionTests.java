/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbit.retry;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.config.StatefulRetryOperationsInterceptorFactoryBean;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.junit.RabbitAvailable;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.support.ContainerUtils;
import org.springframework.core.retry.RetryPolicy;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Artem Bilan
 */
@RabbitAvailable
class RetryCacheExhaustionTests {

	@Test
	void failedMessagesExceedingCacheCapacityDoNotResetRetryBudgets() throws Exception {
		CachingConnectionFactory connectionFactory = new CachingConnectionFactory("localhost");
		RabbitAdmin admin = new RabbitAdmin(connectionFactory);
		String queueName = "retry-cache-exhaustion-" + UUID.randomUUID();
		RabbitTemplate template = new RabbitTemplate(connectionFactory);
		SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(connectionFactory);
		CountDownLatch terminalOutcomes = new CountDownLatch(1001);
		CountDownLatch successfulMessage = new CountDownLatch(1);
		AtomicInteger attempts = new AtomicInteger();
		AtomicInteger recoveries = new AtomicInteger();
		AtomicInteger rejections = new AtomicInteger();
		StatefulRetryOperationsInterceptorFactoryBean factory = new StatefulRetryOperationsInterceptorFactoryBean();
		factory.setRetryPolicy(RetryPolicy.builder().maxRetries(2).delay(Duration.ZERO).build());
		factory.setMessageRecoverer((message, failure) -> {
			recoveries.incrementAndGet();
			terminalOutcomes.countDown();
		});
		container.setQueueNames(queueName);
		container.setPrefetchCount(1500);
		container.setAdviceChain(factory.getObject());
		container.setErrorHandler(failure -> {
			if (ContainerUtils.isAmqpReject(failure)) {
				rejections.incrementAndGet();
				terminalOutcomes.countDown();
			}
		});
		container.setMessageListener(message -> {
			if ("valid".equals(message.getMessageProperties().getMessageId())) {
				successfulMessage.countDown();
				return;
			}
			attempts.incrementAndGet();
			throw new IllegalStateException("Poison message");
		});
		try {
			admin.declareQueue(new Queue(queueName, true, false, true));
			for (int i = 0; i < 1001; i++) {
				MessageProperties properties = new MessageProperties();
				properties.setMessageId("poison-" + i);
				template.send(queueName, new Message(new byte[0], properties));
			}
			container.start();
			assertThat(terminalOutcomes.await(20, TimeUnit.SECONDS)).isTrue();
			assertThat(recoveries.get()).isEqualTo(1000);
			assertThat(rejections.get()).isEqualTo(1);
			assertThat(attempts.get()).isEqualTo(3001);
			MessageProperties properties = new MessageProperties();
			properties.setMessageId("valid");
			template.send(queueName, new Message(new byte[0], properties));
			assertThat(successfulMessage.await(10, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			container.stop();
			admin.deleteQueue(queueName);
			connectionFactory.destroy();
		}
	}

}
