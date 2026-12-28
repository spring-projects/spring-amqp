/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbit.core;

import java.io.IOException;

import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.batch.SimpleBatchingStrategy;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

/**
 * @author Kanaiya Thacker
 *
 * @since 4.2.2
 */
public class BatchingRabbitTemplateReleaseTests {

	private final ConnectionFactory connectionFactory = mock();

	private final Channel channel = mock();

	private final ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();

	@BeforeEach
	void setUp() {
		Connection connection = mock();
		given(this.connectionFactory.createConnection()).willReturn(connection);
		given(connection.createChannel(anyBoolean())).willReturn(this.channel);
		given(this.channel.isOpen()).willReturn(true);
		this.scheduler.initialize();
	}

	@AfterEach
	void tearDown() {
		this.scheduler.destroy();
	}

	@Test
	void pendingBatchIsReleasedAfterRejectedMessage() throws IOException {
		BatchingRabbitTemplate template = new BatchingRabbitTemplate(this.connectionFactory,
				new SimpleBatchingStrategy(10, Integer.MAX_VALUE, 200), this.scheduler);

		template.send("", "one", message("first"));
		assertThatIllegalArgumentException().isThrownBy(() -> template.send("", "two", message("next")));

		verifyPublished("first");
	}

	@Test
	void pendingBatchIsReleasedAfterFailedSend() throws IOException {
		willThrow(new IOException("test"))
				.given(this.channel).basicPublish(anyString(), anyString(), anyBoolean(), any(), eq("first".getBytes()));
		// The second message does not fit into the buffer, so the first one is sent
		BatchingRabbitTemplate template = new BatchingRabbitTemplate(this.connectionFactory,
				new SimpleBatchingStrategy(10, 10, 200), this.scheduler);

		template.send("", "one", message("first"));
		assertThatExceptionOfType(AmqpIOException.class).isThrownBy(() -> template.send("", "one", message("next")));

		verifyPublished("next");
	}

	private void verifyPublished(String body) throws IOException {
		verify(this.channel, timeout(10_000))
				.basicPublish(eq(""), eq("one"), anyBoolean(), any(), eq(body.getBytes()));
	}

	private static Message message(String body) {
		return new Message(body.getBytes(), new MessageProperties());
	}

}
