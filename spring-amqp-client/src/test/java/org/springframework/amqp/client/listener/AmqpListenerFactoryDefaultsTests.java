/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.client.listener;

import org.junit.jupiter.api.Test;

import org.springframework.amqp.client.annotation.AmqpListener;
import org.springframework.amqp.client.config.EnableAmqp;
import org.springframework.amqp.client.config.MethodAmqpMessageListenerContainerFactory;
import org.springframework.amqp.utils.test.TestUtils;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * @author WooSeung Kim
 *
 * @since 4.1.5
 */
class AmqpListenerFactoryDefaultsTests {

	@Test
	void explicitFalseOverridesOnlyTheSpecifiedFactoryDefault() {
		try (var context = new AnnotationConfigApplicationContext(TestConfig.class)) {
			var noRequeue = context.getBean("noRequeue", AmqpMessageListenerContainer.class).getMessageListener();
			assertThat(TestUtils.<Boolean>getPropertyValue(noRequeue, "defaultRequeueRejected")).isFalse();
			assertThat(TestUtils.<Boolean>getPropertyValue(noRequeue, "returnExceptions")).isTrue();

			var noExceptionReply = context.getBean("noExceptionReply", AmqpMessageListenerContainer.class)
					.getMessageListener();
			assertThat(TestUtils.<Boolean>getPropertyValue(noExceptionReply, "defaultRequeueRejected")).isTrue();
			assertThat(TestUtils.<Boolean>getPropertyValue(noExceptionReply, "returnExceptions")).isFalse();
		}
	}

	@Configuration(proxyBeanMethods = false)
	@EnableAmqp
	static class TestConfig {

		@Bean
		MethodAmqpMessageListenerContainerFactory amqpListenerContainerFactory() {
			var factory = new MethodAmqpMessageListenerContainerFactory(mock());
			factory.setAutoStartup(false);
			factory.setDefaultRequeueRejected(true);
			factory.setReturnExceptions(true);
			return factory;
		}

		@AmqpListener(id = "noRequeue", addresses = "/queues/test", defaultRequeueRejected = "false")
		@AmqpListener(id = "noExceptionReply", addresses = "/queues/test", returnExceptions = "false")
		String listen(String payload) {
			return payload;
		}

	}

}
