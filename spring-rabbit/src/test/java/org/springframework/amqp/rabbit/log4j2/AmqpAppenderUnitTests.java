/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbit.log4j2;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import com.rabbitmq.client.Channel;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.DefaultConfiguration;
import org.apache.logging.log4j.core.impl.MutableLogEvent;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.apache.logging.log4j.message.SimpleMessage;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.utils.test.TestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

/**
 * @author Yingzi Zhang
 *
 * @since 4.1.5
 */
public class AmqpAppenderUnitTests {

	@Test
	void asyncAppenderCopiesReusableEvents() throws Exception {
		Configuration configuration = new DefaultConfiguration();
		AmqpAppender appender = AmqpAppender.newBuilder()
				.setConfiguration(configuration)
				.setName("async")
				.setLayout(PatternLayout.newBuilder().setPattern("%m").setConfiguration(configuration).build())
				.setApplicationId("testAppId")
				.setRoutingKeyPattern("%c.%p")
				.setAsync(true)
				.setSenderPoolSize(0)
				.build();
		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		Channel channel = mock();
		given(connectionFactory.createConnection()).willReturn(connection);
		given(connection.createChannel(false)).willReturn(channel);
		TestUtils.<RabbitTemplate>getPropertyValue(appender, "rabbitTemplate").setConnectionFactory(connectionFactory);

		// Log4j clears and reuses the event after 'append()' returns (see 'ReusableLogEventFactory')
		MutableLogEvent event = new MutableLogEvent();
		event.setLoggerName("test");
		event.setLevel(Level.INFO);
		event.setMessage(new SimpleMessage("first"));
		appender.append(event);
		event.clear();
		event.setLoggerName("test");
		event.setLevel(Level.WARN);
		event.setMessage(new SimpleMessage("second"));
		appender.append(event);
		event.clear();

		ExecutorService executor = Executors.newSingleThreadExecutor();
		try {
			executor.execute(appender.new EventSender());
			ArgumentCaptor<String> routingKeys = ArgumentCaptor.forClass(String.class);
			ArgumentCaptor<byte[]> bodies = ArgumentCaptor.forClass(byte[].class);
			verify(channel, timeout(10_000).times(2))
					.basicPublish(eq("logs"), routingKeys.capture(), anyBoolean(), any(), bodies.capture());
			assertThat(routingKeys.getAllValues()).containsExactly("test.INFO", "test.WARN");
			assertThat(bodies.getAllValues()).extracting(String::new).containsExactly("first", "second");
		}
		finally {
			executor.shutdownNow();
			appender.stop();
		}
	}

}
