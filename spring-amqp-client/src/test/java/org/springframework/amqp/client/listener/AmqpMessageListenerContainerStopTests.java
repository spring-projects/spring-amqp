/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.client.listener;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.qpid.protonj2.client.Connection;
import org.apache.qpid.protonj2.client.Receiver;
import org.apache.qpid.protonj2.client.futures.ClientFuture;
import org.apache.qpid.protonj2.client.impl.ClientReceiver;
import org.apache.qpid.protonj2.engine.impl.ProtonReceiver;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;

import org.springframework.amqp.client.AmqpConnectionFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

/**
 * @author Yingzi Zhang
 *
 * @since 4.1.5
 */
class AmqpMessageListenerContainerStopTests {

	@Test
	void consumerWithQueuedDeliveriesIsClosedWhenGracefulShutdownPeriodIsOver() throws Exception {
		ProtonReceiver protonReceiver = mock();
		ClientReceiver receiver = mock(invocation ->
				"protonLink".equals(invocation.getMethod().getName())
						? protonReceiver
						: Answers.RETURNS_DEFAULTS.answer(invocation));
		ClientFuture<Receiver> openFuture = mock();
		given(openFuture.get(anyLong(), any())).willReturn(receiver);
		willReturn(openFuture).given(receiver).openFuture();
		given(receiver.addCredit(100)).willReturn(receiver);
		given(receiver.queuedDeliveries()).willReturn(1L);
		Connection connection = mock();
		given(connection.openReceiver(eq("stop_queue"), any())).willReturn(receiver);
		AmqpConnectionFactory connectionFactory = mock();
		given(connectionFactory.getConnection()).willReturn(connection);
		AmqpMessageListenerContainer container = new AmqpMessageListenerContainer(connectionFactory);
		container.setQueueNames("stop_queue");
		// The consumer is not run, so its queued delivery is never taken
		container.setTaskExecutor(task -> {
		});
		container.setGracefulShutdownPeriod(Duration.ofMillis(100));
		container.setupMessageListener(message -> {
		});
		container.afterPropertiesSet();
		container.start();
		CountDownLatch stopped = new CountDownLatch(1);

		container.stop(stopped::countDown);

		assertThat(stopped.await(10, TimeUnit.SECONDS)).isTrue();
		verify(receiver, timeout(10_000)).close();
	}

}
