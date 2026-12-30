/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbit.listener;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.stream.Stream;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junitpioneer.jupiter.RetryingTest;
import org.mockito.Mockito;

import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.AmqpTimeoutException;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.MessageListener;
import org.springframework.amqp.rabbit.connection.AutoRecoverConnectionNotCurrentlyOpenException;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;
import org.springframework.amqp.utils.test.TestUtils;
import org.springframework.util.MultiValueMap;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * @author Gary Russell
 * @author Artem Bilan
 * @author Alexei Sischin
 * @author WooSeung Kim
 *
 * @since 2.0
 *
 */
public class DirectMessageListenerContainerMockTests {

	@Test
	public void testAlwaysCancelAutoRecoverConsumer() throws Exception {
		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		ChannelProxy channel = mock();
		AutorecoveringChannel rabbitChannel = mock();
		given(channel.getTargetChannel()).willReturn(rabbitChannel);

		given(connectionFactory.createConnection()).willReturn(connection);
		given(connection.createChannel(anyBoolean())).willReturn(channel);
		final AtomicBoolean isOpen = new AtomicBoolean(true);
		willAnswer(i -> isOpen.get()).given(channel).isOpen();
		given(channel.queueDeclarePassive(Mockito.anyString()))
				.willAnswer(invocation -> mock(AMQP.Queue.DeclareOk.class));
		given(channel.basicConsume(anyString(), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
				anyMap(), any(Consumer.class))).willReturn("consumerTag");

		final CountDownLatch latch1 = new CountDownLatch(1);
		final AtomicInteger qos = new AtomicInteger();
		willAnswer(i -> {
			qos.set(i.getArgument(0));
			latch1.countDown();
			return null;
		}).given(channel).basicQos(anyInt(), anyBoolean());
		final CountDownLatch latch2 = new CountDownLatch(1);
		willAnswer(i -> {
			latch2.countDown();
			return null;
		}).given(channel).basicCancel("consumerTag");

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(connectionFactory);
		container.setQueueNames("test");
		container.setPrefetchCount(2);
		container.setMonitorInterval(100);
		container.afterPropertiesSet();
		container.start();

		assertThat(latch1.await(30, TimeUnit.SECONDS)).isTrue();
		assertThat(qos.get()).isEqualTo(2);
		isOpen.set(false);
		assertThat(latch2.await(30, TimeUnit.SECONDS)).isTrue();
		container.stop();
	}

	@RetryingTest(10)
	public void testDeferredAcks() throws Exception {
		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		ChannelProxy channel = mock();
		AutorecoveringChannel rabbitChannel = mock();
		given(channel.getTargetChannel()).willReturn(rabbitChannel);

		given(connectionFactory.createConnection()).willReturn(connection);
		given(connection.createChannel(anyBoolean())).willReturn(channel);
		given(channel.isOpen()).willReturn(true);
		given(channel.queueDeclarePassive(Mockito.anyString()))
				.willAnswer(invocation -> mock(AMQP.Queue.DeclareOk.class));
		final AtomicReference<Consumer> consumer = new AtomicReference<>();
		final CountDownLatch latch1 = new CountDownLatch(1);
		willAnswer(i -> {
			consumer.set(i.getArgument(6));
			consumer.get().handleConsumeOk("consumerTag");
			latch1.countDown();
			return "consumerTag";
		}).given(channel)
				.basicConsume(anyString(), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
						anyMap(), any(Consumer.class));

		final AtomicInteger qos = new AtomicInteger();
		willAnswer(i -> {
			qos.set(i.getArgument(0));
			return null;
		}).given(channel).basicQos(anyInt(), anyBoolean());
		final CountDownLatch latch2 = new CountDownLatch(2);
		final CountDownLatch latch3 = new CountDownLatch(1);
		willAnswer(i -> {
			if (i.getArgument(0).equals(10L) || i.getArgument(0).equals(16L)) {
				latch2.countDown();
			}
			else if (i.getArgument(0).equals(17L)) {
				latch3.countDown();
			}
			return null;
		}).given(channel).basicAck(anyLong(), anyBoolean());
		final CountDownLatch latch4 = new CountDownLatch(1);
		willAnswer(i -> {
			latch4.countDown();
			return null;
		}).given(channel).basicReject(19L, true);

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(connectionFactory);
		container.setQueueNames("test");
		container.setPrefetchCount(2);
		container.setMonitorInterval(100);
		container.setMessagesPerAck(10);
		container.setAckTimeout(100);
		container.setMessageListener(m -> {
			if (m.getMessageProperties().getDeliveryTag() == 19L) {
				throw new RuntimeException("TestNackAndPendingAcks");
			}
		});
		container.afterPropertiesSet();
		container.start();

		assertThat(latch1.await(30, TimeUnit.SECONDS)).isTrue();
		assertThat(qos.get()).isEqualTo(10);
		BasicProperties props = new BasicProperties();
		byte[] body = new byte[1];
		for (long i = 1; i < 16; i++) {
			consumer.get().handleDelivery("consumerTag", envelope(i), props, body);
		}
		Thread.sleep(200);
		consumer.get().handleDelivery("consumerTag", envelope(16), props, body);
		// should get 2 acks #10 and #16 (timeout)
		assertThat(latch2.await(30, TimeUnit.SECONDS)).isTrue();
		consumer.get().handleDelivery("consumerTag", envelope(17), props, body);
		verify(channel).basicAck(10L, true);
		verify(channel).basicAck(16L, true);
		assertThat(latch3.await(10, TimeUnit.SECONDS)).isTrue();
		// monitor task timeout
		verify(channel).basicAck(17L, true);
		consumer.get().handleDelivery("consumerTag", envelope(18), props, body);
		consumer.get().handleDelivery("consumerTag", envelope(19), props, body);
		assertThat(latch4.await(30, TimeUnit.SECONDS)).isTrue();
		// pending acks before the reject
		verify(channel).basicAck(18L, true);
		verify(channel).basicReject(19L, true);
		consumer.get().handleDelivery("consumerTag", envelope(20), props, body);
		final CountDownLatch latch5 = new CountDownLatch(1);
		willAnswer(i -> {
			consumer.get().handleCancelOk("consumerTag");
			latch5.countDown();
			return null;
		}).given(channel).basicCancel("consumerTag");
		Executors.newSingleThreadExecutor().execute(container::stop);
		assertThat(latch5.await(30, TimeUnit.SECONDS)).isTrue();
		// pending acks on stop
		verify(channel).basicAck(20L, true);
	}

	@Test
	void listenerWhichMaySettleDeliveryKeepsTheCumulativeNack() throws Exception {
		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		ChannelProxy channel = mock();
		AutorecoveringChannel rabbitChannel = mock();
		given(channel.getTargetChannel()).willReturn(rabbitChannel);

		given(connectionFactory.createConnection()).willReturn(connection);
		given(connection.createChannel(anyBoolean())).willReturn(channel);
		given(channel.isOpen()).willReturn(true);
		given(channel.queueDeclarePassive(Mockito.anyString()))
				.willAnswer(invocation -> mock(AMQP.Queue.DeclareOk.class));
		AtomicReference<Consumer> consumer = new AtomicReference<>();
		CountDownLatch consumeLatch = new CountDownLatch(1);
		willAnswer(i -> {
			consumer.set(i.getArgument(6));
			consumer.get().handleConsumeOk("consumerTag");
			consumeLatch.countDown();
			return "consumerTag";
		}).given(channel)
				.basicConsume(anyString(), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
						anyMap(), any(Consumer.class));
		CountDownLatch nackLatch = new CountDownLatch(1);
		willAnswer(i -> {
			nackLatch.countDown();
			return null;
		}).given(channel).basicNack(1L, true, true);
		willAnswer(i -> {
			consumer.get().handleCancelOk("consumerTag");
			return null;
		}).given(channel).basicCancel("consumerTag");

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(connectionFactory);
		container.setQueueNames("test");
		// A ChannelAwareMessageListener is given the channel, so it may settle the delivery itself.
		container.setMessageListener((ChannelAwareMessageListener) (message, channelForListener) -> {
			throw new RuntimeException("test");
		});
		container.afterPropertiesSet();
		container.start();

		assertThat(consumeLatch.await(30, TimeUnit.SECONDS)).isTrue();
		consumer.get().handleDelivery("consumerTag", envelope(1), new BasicProperties(), new byte[1]);
		assertThat(nackLatch.await(30, TimeUnit.SECONDS)).isTrue();

		// An individual reject of a delivery settled by the listener would close the whole channel.
		verify(channel, never()).basicReject(anyLong(), anyBoolean());
		verify(channel).basicNack(1L, true, true);
		container.stop();
	}

	@Test
	public void testRemoveQueuesWhileNotConnected() throws Exception {
		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		ChannelProxy channel = mock();
		AutorecoveringChannel rabbitChannel = mock();
		given(channel.getTargetChannel()).willReturn(rabbitChannel);

		given(connectionFactory.createConnection()).willReturn(connection);
		given(connection.createChannel(anyBoolean())).willReturn(channel);
		final AtomicBoolean isOpen = new AtomicBoolean(true);
		willAnswer(i -> isOpen.get()).given(channel).isOpen();
		given(channel.queueDeclarePassive(Mockito.anyString()))
				.willAnswer(invocation -> mock(AMQP.Queue.DeclareOk.class));

		final CountDownLatch latch1 = new CountDownLatch(2);
		final CountDownLatch latch3 = new CountDownLatch(3);

		willAnswer(i -> {
			latch3.countDown();
			return "consumerTag";
		}).given(channel)
				.basicConsume(anyString(), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
						anyMap(), any(Consumer.class));

		final AtomicInteger qos = new AtomicInteger();
		willAnswer(i -> {
			qos.set(i.getArgument(0));
			latch1.countDown();
			return null;
		}).given(channel).basicQos(anyInt(), anyBoolean());
		final CountDownLatch latch2 = new CountDownLatch(2);
		willAnswer(i -> {
			latch2.countDown();
			if (latch2.getCount() == 0) {
				// Avoid a race with the monitor task restarting test2 while isOpen is still false,
				// which would cause it to be immediately cancelled and restarted again.
				isOpen.set(true);
			}
			return null;
		}).given(channel).basicCancel("consumerTag");

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(connectionFactory);
		container.setQueueNames("test1", "test2");
		container.setPrefetchCount(2);
		container.setMonitorInterval(100);
		container.setFailedDeclarationRetryInterval(100);
		container.setRecoveryInterval(100);
		container.setShutdownTimeout(1);
		container.afterPropertiesSet();
		container.start();

		assertThat(latch1.await(30, TimeUnit.SECONDS)).isTrue();
		assertThat(qos.get()).isEqualTo(2);
		isOpen.set(false);
		container.removeQueueNames("test1");
		assertThat(latch2.await(30, TimeUnit.SECONDS)).isTrue();
		isOpen.set(true);
		assertThat(latch3.await(30, TimeUnit.SECONDS)).isTrue();

		verify(channel, times(1)).basicConsume(eq("test1"), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
				anyMap(), any(Consumer.class));
		verify(channel, times(2)).basicConsume(eq("test2"), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
				anyMap(), any(Consumer.class));

		container.stop();
	}

	@Test
	void lateCancelOfConsumerOfRemovedQueueDoesNotRestartItAfterQueueIsAddedBack() throws Exception {
		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		ChannelProxy channel = mock();
		AutorecoveringChannel rabbitChannel = mock();
		given(channel.getTargetChannel()).willReturn(rabbitChannel);

		given(connectionFactory.createConnection()).willReturn(connection);
		given(connection.createChannel(anyBoolean())).willReturn(channel);
		given(channel.isOpen()).willReturn(true);
		given(channel.queueDeclarePassive(Mockito.anyString()))
				.willAnswer(invocation -> mock(AMQP.Queue.DeclareOk.class));
		List<Consumer> replyConsumers = new CopyOnWriteArrayList<>();
		willAnswer(i -> {
			if ("replies".equals(i.getArgument(0))) {
				replyConsumers.add(i.getArgument(6));
			}
			return "consumerTag";
		}).given(channel)
				.basicConsume(anyString(), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
						anyMap(), any(Consumer.class));

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(connectionFactory);
		container.setQueueNames("requests");
		container.setMonitorInterval(100);
		container.setFailedDeclarationRetryInterval(100);
		container.afterPropertiesSet();
		container.start();

		container.addQueueNames("replies");
		await().until(() -> replyConsumers.size() == 1);
		container.removeQueueNames("replies");
		container.addQueueNames("replies");
		await().until(() -> replyConsumers.size() == 2);

		// The broker cancels the consumer that was canceled by the removal only after the queue was added back
		replyConsumers.get(0).handleCancel("consumerTag");

		verify(channel, after(1000).times(2)).basicConsume(eq("replies"), anyBoolean(), anyString(), anyBoolean(),
				anyBoolean(), anyMap(), any(Consumer.class));

		container.stop();
	}

	@Test
	void consumerAwaitingRestartIsNotRestartedOnceItsQueueIsRemoved() throws Exception {
		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		ChannelProxy channel = mock();
		AutorecoveringChannel rabbitChannel = mock();
		given(channel.getTargetChannel()).willReturn(rabbitChannel);

		given(connectionFactory.createConnection()).willReturn(connection);
		given(connection.createChannel(anyBoolean())).willReturn(channel);
		given(channel.isOpen()).willReturn(true);
		given(channel.queueDeclarePassive(Mockito.anyString()))
				.willAnswer(invocation -> mock(AMQP.Queue.DeclareOk.class));
		CountDownLatch missingQueueLatch = new CountDownLatch(2);
		willAnswer(i -> {
			missingQueueLatch.countDown();
			throw new IOException("intended - missing queue");
		}).given(channel).queueDeclarePassive("missing");
		given(channel.basicConsume(anyString(), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
				anyMap(), any(Consumer.class))).willReturn("consumerTag");

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(connectionFactory);
		container.setQueueNames("requests");
		container.setMonitorInterval(100);
		container.setFailedDeclarationRetryInterval(100);
		container.afterPropertiesSet();
		container.start();

		container.addQueueNames("missing");
		// The monitor keeps retrying the consumer of the missing queue
		assertThat(missingQueueLatch.await(30, TimeUnit.SECONDS)).isTrue();
		container.removeQueueNames("missing");
		Mockito.clearInvocations(channel);

		verify(channel, after(1000).never()).queueDeclarePassive("missing");

		container.stop();
	}

	@Test
	public void testMonitorCancelsAfterBadAckEvenIfChannelReportsOpen() throws Exception {
		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		ChannelProxy channel = mock();
		Channel rabbitChannel = mock();
		given(channel.getTargetChannel()).willReturn(rabbitChannel);

		given(connectionFactory.createConnection()).willReturn(connection);
		given(connection.createChannel(anyBoolean())).willReturn(channel);
		given(channel.isOpen()).willReturn(true);
		given(channel.queueDeclarePassive(Mockito.anyString()))
				.willAnswer(invocation -> mock(AMQP.Queue.DeclareOk.class));
		AtomicReference<Consumer> consumer = new AtomicReference<>();
		final CountDownLatch latch1 = new CountDownLatch(1);
		final CountDownLatch latch2 = new CountDownLatch(1);
		willAnswer(inv -> {
			consumer.set(inv.getArgument(6));
			latch1.countDown();
			return "consumerTag";
		}).given(channel).basicConsume(anyString(), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
				anyMap(), any(Consumer.class));

		willThrow(new RuntimeException("bad ack")).given(channel).basicAck(1L, false);
		willAnswer(inv -> {
			consumer.get().handleCancelOk("consumerTag");
			latch2.countDown();
			return null;
		}).given(channel).basicCancel("consumerTag");

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(connectionFactory);
		container.setQueueNames("test");
		container.setPrefetchCount(2);
		container.setMonitorInterval(100);
		container.setMessageListener(mock(MessageListener.class));
		container.afterPropertiesSet();
		container.start();

		assertThat(latch1.await(30, TimeUnit.SECONDS)).isTrue();
		consumer.get().handleDelivery("consumerTag", envelope(1L), new BasicProperties(), new byte[1]);
		assertThat(latch2.await(30, TimeUnit.SECONDS)).isTrue();
		container.stop();
	}

	@Test
	public void testMonitorCancelsAfterTargetChannelChanges() throws Exception {
		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		ChannelProxy channel = mock();
		Channel rabbitChannel1 = mock();
		Channel rabbitChannel2 = mock();
		AtomicReference<Channel> target = new AtomicReference<>(rabbitChannel1);
		willAnswer(inv -> target.get()).given(channel).getTargetChannel();

		given(connectionFactory.createConnection()).willReturn(connection);
		given(connection.createChannel(anyBoolean())).willReturn(channel);
		given(channel.isOpen()).willReturn(true);
		given(channel.queueDeclarePassive(Mockito.anyString()))
				.willAnswer(invocation -> mock(AMQP.Queue.DeclareOk.class));
		AtomicReference<Consumer> consumer = new AtomicReference<>();
		final CountDownLatch latch1 = new CountDownLatch(1);
		final CountDownLatch latch2 = new CountDownLatch(1);
		willAnswer(inv -> {
			consumer.set(inv.getArgument(6));
			latch1.countDown();
			return "consumerTag";
		}).given(channel).basicConsume(anyString(), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
				anyMap(), any(Consumer.class));

		willAnswer(inv -> {
			consumer.get().handleCancelOk("consumerTag");
			latch2.countDown();
			return null;
		}).given(channel).basicCancel("consumerTag");

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(connectionFactory);
		container.setQueueNames("test");
		container.setPrefetchCount(2);
		container.setMonitorInterval(100);
		container.setMessageListener(msg -> target.set(rabbitChannel2));
		container.setAcknowledgeMode(AcknowledgeMode.MANUAL);
		container.afterPropertiesSet();
		container.start();

		assertThat(latch1.await(30, TimeUnit.SECONDS)).isTrue();
		consumer.get().handleDelivery("consumerTag", envelope(1L), new BasicProperties(), new byte[1]);
		assertThat(latch2.await(30, TimeUnit.SECONDS)).isTrue();
		container.stop();
	}

	@Test
	void monitorTaskThreadName() {
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(mock());
		assertThat(container.getListenerId()).isEqualTo("not.a.Spring.bean");
		container.setBeanName("aBean");
		assertThat(container.getListenerId()).isEqualTo("aBean");
		container.setListenerId("id");
		assertThat(container.getListenerId()).isEqualTo("id");
		container.afterPropertiesSet();
		assertThat(container).extracting("taskScheduler")
				.extracting("threadNamePrefix")
				.asString()
				.startsWith("id-consumerMonitor");

		container = new DirectMessageListenerContainer(mock());
		container.setBeanName("aBean");
		container.afterPropertiesSet();
		assertThat(container).extracting("taskScheduler")
				.extracting("threadNamePrefix")
				.asString()
				.startsWith("aBean-consumerMonitor");
	}

	@MethodSource("transientExceptions")
	@ParameterizedTest
	public void keepsConnectionAttemptsRegardlessExceptionAtChannelCreationAtStart(
			Supplier<? extends Exception> exceptionSupplier) throws Exception {

		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		Channel channel = mock();

		CountDownLatch createChannelAttemptsLatch = new CountDownLatch(10);
		given(connectionFactory.createConnection()).willReturn(connection);
		AtomicBoolean simulateFailure = new AtomicBoolean(true);
		given(connection.createChannel(anyBoolean())).will(i -> {
			if (simulateFailure.get()) {
				createChannelAttemptsLatch.countDown();
				throw exceptionSupplier.get();
			}
			return channel;
		});
		given(channel.isOpen()).willAnswer(i -> !simulateFailure.get());

		DirectMessageListenerContainer container = buildContainerForReconnectionTest(connectionFactory);
		container.start();
		assertActiveConsumerCount(container, 0);
		assertConsumersByQueue(container, 0);
		assertThat(createChannelAttemptsLatch.await(10, TimeUnit.SECONDS)).isTrue();
		simulateFailure.set(false);
		assertActiveConsumerCount(container, 6);
		assertConsumersByQueue(container, 2);

		container.stop();
		assertActiveConsumerCount(container, 0);
		assertConsumersByQueue(container, 0);
	}

	@MethodSource("transientExceptions")
	@ParameterizedTest
	public void keepsConnectionAttemptsRegardlessExceptionAtChannelCreationAtRestart(
			Supplier<? extends Exception> exceptionSupplier) throws Exception {

		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		Channel channel = mock();

		CountDownLatch createChannelAttemptsLatch = new CountDownLatch(10);
		given(connectionFactory.createConnection()).willReturn(connection);
		AtomicBoolean simulateFailure = new AtomicBoolean(false);
		given(connection.createChannel(anyBoolean())).will(i -> {
			if (simulateFailure.get()) {
				createChannelAttemptsLatch.countDown();
				throw exceptionSupplier.get();
			}
			return channel;
		});
		given(channel.isOpen()).willAnswer(i -> !simulateFailure.get());

		DirectMessageListenerContainer container = buildContainerForReconnectionTest(connectionFactory);
		container.start();
		assertActiveConsumerCount(container, 6);
		assertConsumersByQueue(container, 2);
		simulateFailure.set(true);
		assertActiveConsumerCount(container, 0);
		assertConsumersByQueue(container, 2);
		assertThat(createChannelAttemptsLatch.await(10, TimeUnit.SECONDS)).isTrue();
		simulateFailure.set(false);
		assertActiveConsumerCount(container, 6);
		assertConsumersByQueue(container, 2);

		container.stop();
		assertActiveConsumerCount(container, 0);
		assertConsumersByQueue(container, 0);
	}

	@MethodSource("transientExceptions")
	@ParameterizedTest
	public void keepsConnectionAttemptsRegardlessExceptionAtConnectionCreationAtStart(
			Supplier<? extends Exception> exceptionSupplier) throws Exception {

		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		Channel channel = mock();

		CountDownLatch createConnectionAttemptsLatch = new CountDownLatch(10);
		AtomicBoolean simulateFailure = new AtomicBoolean(true);
		given(connectionFactory.createConnection()).will(i -> {
			if (simulateFailure.get()) {
				createConnectionAttemptsLatch.countDown();
				throw exceptionSupplier.get();
			}
			return connection;
		});
		given(connection.createChannel(anyBoolean())).willReturn(channel);
		given(channel.isOpen()).willAnswer(i -> !simulateFailure.get());

		DirectMessageListenerContainer container = buildContainerForReconnectionTest(connectionFactory);
		container.start();
		assertActiveConsumerCount(container, 0);
		assertConsumersByQueue(container, 0);
		assertThat(createConnectionAttemptsLatch.await(10, TimeUnit.SECONDS)).isTrue();
		simulateFailure.set(false);
		assertActiveConsumerCount(container, 6);
		assertConsumersByQueue(container, 2);

		container.stop();
		assertActiveConsumerCount(container, 0);
		assertConsumersByQueue(container, 0);
	}

	@MethodSource("transientExceptions")
	@ParameterizedTest
	public void keepsConnectionAttemptsRegardlessExceptionAtConnectionCreationAtRestart(
			Supplier<? extends Exception> exceptionSupplier) throws Exception {

		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		Channel channel = mock();

		CountDownLatch createConnectionAttemptsLatch = new CountDownLatch(10);
		AtomicBoolean simulateFailure = new AtomicBoolean(false);
		given(connectionFactory.createConnection()).will(i -> {
			if (simulateFailure.get()) {
				createConnectionAttemptsLatch.countDown();
				throw exceptionSupplier.get();
			}
			return connection;
		});
		given(connection.createChannel(anyBoolean())).willReturn(channel);
		given(channel.isOpen()).willAnswer(i -> !simulateFailure.get());

		DirectMessageListenerContainer container = buildContainerForReconnectionTest(connectionFactory);
		container.start();
		assertActiveConsumerCount(container, 6);
		assertConsumersByQueue(container, 2);
		simulateFailure.set(true);
		assertActiveConsumerCount(container, 0);
		assertConsumersByQueue(container, 2);
		assertThat(createConnectionAttemptsLatch.await(10, TimeUnit.SECONDS)).isTrue();
		simulateFailure.set(false);
		assertActiveConsumerCount(container, 6);
		assertConsumersByQueue(container, 2);

		container.stop();
		assertActiveConsumerCount(container, 0);
		assertConsumersByQueue(container, 0);
	}

	@Test
	void monitorDoesNotRepeatDeferredAckInProgress() throws Exception {
		ChannelProxy channel = mock();
		AtomicInteger monitorRuns = new AtomicInteger();
		AtomicReference<Consumer> consumer = new AtomicReference<>();
		DirectMessageListenerContainer container = deferredAcksContainer(channel, consumer, monitorRuns);
		container.setMessagesPerAck(2);
		container.setMonitorInterval(10);
		AtomicBoolean firstAck = new AtomicBoolean(true);
		willAnswer(i -> {
			if (firstAck.getAndSet(false)) {
				// the second run starts during this ack, so it has to pass this consumer to complete
				int runs = monitorRuns.get();
				await().until(() -> monitorRuns.get() >= runs + 2);
			}
			return null;
		}).given(channel).basicAck(2L, true);
		container.start();

		await().until(() -> consumer.get() != null);
		consumer.get().handleDelivery("consumerTag", envelope(1), new BasicProperties(), new byte[1]);
		consumer.get().handleDelivery("consumerTag", envelope(2), new BasicProperties(), new byte[1]);
		container.stop();
		verify(channel).basicAck(2L, true);
	}

	@Test
	void deliveryDuringMonitorAckIsStillAcked() throws Exception {
		ChannelProxy channel = mock();
		AtomicReference<Consumer> consumer = new AtomicReference<>();
		DirectMessageListenerContainer container = deferredAcksContainer(channel, consumer, new AtomicInteger());
		container.setMessagesPerAck(10);
		container.setAckTimeout(1);
		container.setMonitorInterval(10);
		willAnswer(i -> {
			CompletableFuture<Void> delivery = CompletableFuture.runAsync(() -> {
				try {
					consumer.get().handleDelivery("consumerTag", envelope(2), new BasicProperties(), new byte[1]);
				}
				catch (IOException ex) {
					throw new IllegalStateException(ex);
				}
			});
			ReentrantLock lock = TestUtils.getPropertyValue(consumer.get(), "lock");
			await().until(() -> delivery.isDone() || lock.hasQueuedThreads());
			return null;
		}).given(channel).basicAck(1L, true);
		container.start();

		await().until(() -> consumer.get() != null);
		consumer.get().handleDelivery("consumerTag", envelope(1), new BasicProperties(), new byte[1]);
		verify(channel, timeout(10_000)).basicAck(2L, true);
		container.stop();
	}

	@Test
	void deferredAckIsNotRepeatedWhenAckListenerRemovesQueue() throws Exception {
		ChannelProxy channel = mock();
		AtomicReference<Consumer> consumer = new AtomicReference<>();
		DirectMessageListenerContainer container = deferredAcksContainer(channel, consumer, new AtomicInteger());
		container.setMessagesPerAck(2);
		container.setMessageAckListener((success, deliveryTag, cause) -> container.removeQueueNames("test"));
		container.start();

		await().until(() -> consumer.get() != null);
		consumer.get().handleDelivery("consumerTag", envelope(1), new BasicProperties(), new byte[1]);
		consumer.get().handleDelivery("consumerTag", envelope(2), new BasicProperties(), new byte[1]);
		verify(channel).basicCancel("consumerTag");
		verify(channel).basicAck(2L, true);
		container.stop();
	}

	private static DirectMessageListenerContainer deferredAcksContainer(ChannelProxy channel,
			AtomicReference<Consumer> consumer, AtomicInteger monitorRuns) throws IOException {

		ConnectionFactory connectionFactory = mock();
		Connection connection = mock();
		given(connectionFactory.createConnection()).willReturn(connection);
		given(connection.createChannel(anyBoolean())).willReturn(channel);
		AutorecoveringChannel rabbitChannel = mock();
		given(channel.getTargetChannel()).willReturn(rabbitChannel);
		given(channel.isOpen()).willReturn(true);
		given(channel.queueDeclarePassive(anyString())).willAnswer(i -> mock(AMQP.Queue.DeclareOk.class));
		willAnswer(i -> {
			consumer.set(i.getArgument(6));
			return "consumerTag";
		}).given(channel)
				.basicConsume(anyString(), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
						anyMap(), any(Consumer.class));
		willAnswer(i -> {
			consumer.get().handleCancelOk("consumerTag");
			return null;
		}).given(channel).basicCancel("consumerTag");

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(connectionFactory) {

			@Override
			protected void processMonitorTask() {
				monitorRuns.incrementAndGet();
			}

		};
		container.setQueueNames("test");
		container.setMessageListener(m -> {
		});
		return container;
	}

	private static DirectMessageListenerContainer buildContainerForReconnectionTest(
			ConnectionFactory connectionFactory) {

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(connectionFactory);
		container.setQueueNames("test1", "test2");
		container.setConsumersPerQueue(3);
		container.setMonitorInterval(100);
		container.setFailedDeclarationRetryInterval(100);
		container.setRecoveryBackOff(new FixedBackOff(100, 10));
		container.setShutdownTimeout(100);
		container.afterPropertiesSet();
		return container;
	}

	private static Stream<Arguments> transientExceptions() {
		RuntimeException dummyCause = new RuntimeException("Test cause");
		String msg = "Test exception";
		return Stream.of(
				Arguments.of(Named.named("AmqpTimeoutException",
						(Supplier<? extends Exception>) () -> new AmqpTimeoutException(msg))),
				Arguments.of(Named.named("AmqpConnectException",
						(Supplier<? extends Exception>) () -> new AmqpConnectException(msg, dummyCause))),
				Arguments.of(Named.named("AmqpIOException",
						(Supplier<? extends Exception>) () -> new AmqpIOException(msg, dummyCause))),
				Arguments.of(Named.named("AutoRecoverConnectionNotCurrentlyOpenException",
						(Supplier<? extends Exception>) () -> new AutoRecoverConnectionNotCurrentlyOpenException(msg)))
		);
	}

	private static void assertActiveConsumerCount(AbstractMessageListenerContainer container, int expected) {
		Collection<?> consumers = TestUtils.getPropertyValue(container, "consumers");
		await().with().pollDelay(Duration.ZERO).atMost(Duration.ofSeconds(10))
				.until(consumers::size, v -> v == expected);
	}

	private static void assertConsumersByQueue(AbstractMessageListenerContainer container, int expected) {
		MultiValueMap<?, ?> consumersByQueue = TestUtils.getPropertyValue(container, "consumersByQueue");
		await().with().pollDelay(Duration.ZERO).atMost(Duration.ofSeconds(10))
				.until(consumersByQueue::size, v -> v == expected);
	}

	private static Envelope envelope(long tag) {
		return new Envelope(tag, false, "", "");
	}

}
