/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbit.listener;

import java.io.IOException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.ShutdownSignalException;
import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentCaptor;

import org.springframework.amqp.AmqpAuthenticationException;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageListener;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ChannelListener;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.junit.BrokerRunningSupport;
import org.springframework.amqp.rabbit.junit.LogLevels;
import org.springframework.amqp.rabbit.junit.RabbitAvailable;
import org.springframework.amqp.rabbit.junit.RabbitAvailableCondition;
import org.springframework.amqp.rabbit.listener.DirectReplyToMessageListenerContainer.ChannelHolder;
import org.springframework.amqp.rabbit.listener.adapter.MessageListenerAdapter;
import org.springframework.amqp.rabbit.listener.adapter.ReplyingMessageListener;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;
import org.springframework.amqp.rabbit.support.ArgumentBuilder;
import org.springframework.amqp.rabbit.test.RabbitMQProxy;
import org.springframework.amqp.support.ConsumerTagStrategy;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.amqp.utils.test.TestUtils;
import org.springframework.context.ApplicationContext;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.util.MultiValueMap;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.fail;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * @author Gary Russell
 * @author Artem Bilan
 * @author Alex Panchenko
 * @author Cao Weibo
 * @author Alexei Sischin
 * @author WooSeung Kim
 *
 * @since 2.0
 *
 */
@RabbitAvailable(queues = {DirectMessageListenerContainerIntegrationTests.Q1,
		DirectMessageListenerContainerIntegrationTests.Q2,
		DirectMessageListenerContainerIntegrationTests.Q3,
		DirectMessageListenerContainerIntegrationTests.EQ1,
		DirectMessageListenerContainerIntegrationTests.EQ2,
		DirectMessageListenerContainerIntegrationTests.DLQ1})
@LogLevels(classes = {CachingConnectionFactory.class, DirectReplyToMessageListenerContainer.class,
		DirectMessageListenerContainer.class, DirectMessageListenerContainerIntegrationTests.class},
		level = "DEBUG")
public class DirectMessageListenerContainerIntegrationTests {

	public static final String Q1 = "testQ1.DirectMessageListenerContainerIntegrationTests";

	public static final String Q2 = "testQ2.DirectMessageListenerContainerIntegrationTests";

	public static final String Q3 = "testQ3.DirectMessageListenerContainerIntegrationTests";

	public static final String EQ1 = "eventTestQ1.DirectMessageListenerContainerIntegrationTests";

	public static final String EQ2 = "eventTestQ2.DirectMessageListenerContainerIntegrationTests";

	public static final String DLQ1 = "testDLQ1.DirectMessageListenerContainerIntegrationTests";

	private static final String MISSING = "missing.DirectMessageListenerContainerIntegrationTests";

	private static CachingConnectionFactory adminCf;

	private static RabbitAdmin admin;

	private String testName;

	@BeforeAll
	public static void setUp() {
		adminCf = new CachingConnectionFactory(RabbitAvailableCondition.getBrokerRunning().getConnectionFactory());
		admin = new RabbitAdmin(adminCf);
	}

	@AfterAll
	public static void tearDown() {
		adminCf.destroy();
	}

	@BeforeEach
	public void captureTestName(TestInfo info) {
		this.testName = info.getDisplayName();
	}

	@Test
	void authFailed() {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		cf.setUsername("junk");
		DirectMessageListenerContainer dmlc = new DirectMessageListenerContainer(cf);
		dmlc.setPossibleAuthenticationFailureFatal(true);
		assertThatExceptionOfType(AmqpAuthenticationException.class).isThrownBy(() -> dmlc.start());
	}

	@Test
	public void testSimple() {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setThreadNamePrefix("client-");
		executor.afterPropertiesSet();
		cf.setExecutor(executor);
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setQueueNames(Q1, Q2);
		container.setConsumersPerQueue(2);
		container.setMessageListener(
				new MessageListenerAdapter(
						(ReplyingMessageListener<String, String>) in -> {
							if ("foo".equals(in) || "bar".equals(in)) {
								return in.toUpperCase();
							}
							else {
								return null;
							}
						}));
		container.setBeanName("simple");
		container.setConsumerTagStrategy(new Tag());
		container.afterPropertiesSet();
		container.start();
		RabbitTemplate template = new RabbitTemplate(cf);
		assertThat(template.convertSendAndReceive(Q1, "foo")).isEqualTo("FOO");
		assertThat(template.convertSendAndReceive(Q2, "bar")).isEqualTo("BAR");
		container.stop();
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();
		assertThat(activeConsumerCount(container, 0)).isTrue();
		assertThat(TestUtils.<MultiValueMap<?, ?>>getPropertyValue(container, "consumersByQueue")).isEmpty();
		template.stop();
		cf.destroy();
		executor.destroy();
	}

	@MethodSource("networkProblems")
	@ParameterizedTest
	public void testRecoveringFromNetworkProblemsAtInitialConnection(
			java.util.function.Consumer<RabbitMQProxy> startProblem,
			java.util.function.Consumer<RabbitMQProxy> resolveProblem
	) throws Exception {

		// Prepare
		RecoveryTestPrerequisites prerequisites = prepareRecoveryTest();
		RabbitMQProxy rabbitMQProxy = prerequisites.rabbitMqProxy();
		ThreadPoolTaskExecutor executor = prerequisites.executor();
		CachingConnectionFactory cf = prerequisites.cf();
		DirectMessageListenerContainer container = prerequisites.container();
		AtomicReference<String> expectedMessage = prerequisites.expectedMessage();
		ThreadPoolTaskExecutor templateExecutor = prerequisites.templateExecutor();
		RabbitTemplate template = prerequisites.template();

		// Simulate network problems during container start
		startProblem.accept(rabbitMQProxy);
		container.start();
		assertThat(lastRestartAttemptUpdates(container, 5)).isTrue();
		await().until(container::isActive);
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();

		// Stop simulating network problems. Container should recover and process messages.
		resolveProblem.accept(rabbitMQProxy);
		assertThat(consumersOnQueue(Q1, 1)).isTrue();
		assertThat(consumersOnQueue(Q2, 1)).isTrue();
		assertThat(activeConsumerCount(container, 2)).isTrue();
		expectedMessage.set("message-1");
		template.convertAndSend(Q1, "message-1");
		await().until(() -> Objects.isNull(expectedMessage.get()));
		expectedMessage.set("message-2");
		template.convertAndSend(Q2, "message-2");
		await().atMost(Duration.ofSeconds(30)).until(() -> Objects.isNull(expectedMessage.get()));

		// Check correct termination
		container.stop();
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();
		assertThat(activeConsumerCount(container, 0)).isTrue();
		assertThat(TestUtils.<MultiValueMap<?, ?>>getPropertyValue(container, "consumersByQueue")).isEmpty();

		// Cleanup
		template.stop();
		templateExecutor.destroy();
		cf.destroy();
		executor.destroy();
		rabbitMQProxy.close();
	}

	@MethodSource("networkProblems")
	@ParameterizedTest
	public void testRecoveringFromNetworkProblemsAfterInitialConnection(
			java.util.function.Consumer<RabbitMQProxy> startProblem,
			java.util.function.Consumer<RabbitMQProxy> resolveProblem
	) throws Exception {

		// Prepare
		RecoveryTestPrerequisites prerequisites = prepareRecoveryTest();
		RabbitMQProxy rabbitMQProxy = prerequisites.rabbitMqProxy();
		ThreadPoolTaskExecutor executor = prerequisites.executor();
		CachingConnectionFactory cf = prerequisites.cf();
		DirectMessageListenerContainer container = prerequisites.container();
		AtomicReference<String> expectedMessage = prerequisites.expectedMessage();
		ThreadPoolTaskExecutor templateExecutor = prerequisites.templateExecutor();
		RabbitTemplate template = prerequisites.template();

		// Let container start and connect
		container.start();
		await().until(container::isActive);
		assertThat(consumersOnQueue(Q1, 1)).isTrue();
		assertThat(consumersOnQueue(Q2, 1)).isTrue();

		// Simulate network problems for some time
		startProblem.accept(rabbitMQProxy);
		assertThat(lastRestartAttemptUpdates(container, 5)).isTrue();
		resolveProblem.accept(rabbitMQProxy);

		// Container should recover and process messages
		assertThat(consumersOnQueue(Q1, 1)).isTrue();
		assertThat(consumersOnQueue(Q2, 1)).isTrue();
		assertThat(activeConsumerCount(container, 2)).isTrue();
		expectedMessage.set("message-1");
		template.convertAndSend(Q1, "message-1");
		await().until(() -> Objects.isNull(expectedMessage.get()));
		expectedMessage.set("message-2");
		template.convertAndSend(Q2, "message-2");
		await().atMost(Duration.ofSeconds(30)).until(() -> Objects.isNull(expectedMessage.get()));

		// Check correct termination
		container.stop();
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();
		assertThat(activeConsumerCount(container, 0)).isTrue();
		assertThat(TestUtils.<MultiValueMap<?, ?>>getPropertyValue(container, "consumersByQueue")).isEmpty();

		// Cleanup
		template.stop();
		templateExecutor.destroy();
		cf.destroy();
		executor.destroy();
		rabbitMQProxy.close();
	}

	private RecoveryTestPrerequisites prepareRecoveryTest() throws Exception {
		RabbitMQProxy rabbitMqProxy = new RabbitMQProxy();
		int rabbitMqProxyPort = rabbitMqProxy.start();

		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setThreadNamePrefix("client-");
		executor.afterPropertiesSet();

		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		cf.setRequestedHeartBeat(1);
		cf.getRabbitConnectionFactory().setHandshakeTimeout(1000);
		cf.setPort(rabbitMqProxyPort);
		cf.setExecutor(executor);

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setBeanName("simple");
		container.setQueueNames(Q1, Q2);
		container.setMonitorInterval(1000);
		container.setFailedDeclarationRetryInterval(1000);
		container.setRecoveryBackOff(new FixedBackOff(1000));
		container.setShutdownTimeout(1000);
		container.setConsumerTagStrategy(new Tag());
		AtomicReference<String> expectedMessage = new AtomicReference<>();
		container.setMessageListener((message -> {
			String s = new String(message.getBody());
			if (!expectedMessage.compareAndSet(s.intern(), null)) {
				fail("Received unexpected message: %s".formatted(s));
			}
		}));
		container.afterPropertiesSet();

		ThreadPoolTaskExecutor templateExecutor = new ThreadPoolTaskExecutor();
		templateExecutor.setThreadNamePrefix("rabbit-template-");
		templateExecutor.afterPropertiesSet();
		CachingConnectionFactory cf2 = new CachingConnectionFactory("localhost");
		cf2.setExecutor(templateExecutor);
		RabbitTemplate template = new RabbitTemplate(cf2);

		rabbitMqProxy.awaitStarted();

		return new RecoveryTestPrerequisites(
				rabbitMqProxy, executor, cf, container, expectedMessage, templateExecutor, template);
	}

	@Test
	public void testBadHost() throws InterruptedException {
		CachingConnectionFactory cf = new CachingConnectionFactory("this.host.does.not.exist");
		cf.setAddressResolver(() -> {
			throw new UnknownHostException("Test Unknown Host");
		});
		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setThreadNamePrefix("client-");
		executor.afterPropertiesSet();
		cf.setExecutor(executor);
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setQueueNames("dummy");
		container.setConsumersPerQueue(2);
		container.setMessageListener(in -> {
		});
		container.setBeanName("badHost");
		container.setConsumerTagStrategy(new Tag());
		CountDownLatch latch = new CountDownLatch(1);
		container.setApplicationEventPublisher(ev -> {
			if (ev instanceof ListenerContainerConsumerFailedEvent) {
				latch.countDown();
			}
		});
		container.setRecoveryInterval(100);
		container.afterPropertiesSet();
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		cf.destroy();
		executor.destroy();
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testAdvice() throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setQueueNames(Q1, Q2);
		container.setConsumersPerQueue(2);
		final CountDownLatch latch = new CountDownLatch(2);
		container.setMessageListener(m -> latch.countDown());
		final CountDownLatch adviceLatch = new CountDownLatch(2);
		MethodInterceptor advice = i -> {
			adviceLatch.countDown();
			return i.proceed();
		};
		container.setAdviceChain(advice);
		container.setBeanName("advice");
		container.setConsumerTagStrategy(new Tag());
		container.afterPropertiesSet();
		container.start();
		RabbitTemplate template = new RabbitTemplate(cf);
		template.convertAndSend(Q1, "foo");
		template.convertAndSend(Q1, "bar");
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(adviceLatch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();
		assertThat(activeConsumerCount(container, 0)).isTrue();
		assertThat(TestUtils.<MultiValueMap<?, ?>>getPropertyValue(container, "consumersByQueue")).isEmpty();
		cf.destroy();
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testQueueManagement() throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setThreadNamePrefix("client-");
		executor.afterPropertiesSet();
		cf.setExecutor(executor);
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setConsumersPerQueue(2);
		container.setMessageListener(new MessageListenerAdapter((ReplyingMessageListener<String, String>) in -> {
			if ("foo".equals(in) || "bar".equals(in)) {
				return in.toUpperCase();
			}
			else {
				return null;
			}
		}));
		container.setBeanName("qManage");
		container.setConsumerTagStrategy(new Tag());
		container.afterPropertiesSet();
		container.start();
		container.addQueueNames(Q1, Q2);
		assertThat(consumersOnQueue(Q1, 2)).isTrue();
		assertThat(consumersOnQueue(Q2, 2)).isTrue();
		RabbitTemplate template = new RabbitTemplate(cf);
		assertThat(template.convertSendAndReceive(Q1, "foo")).isEqualTo("FOO");
		assertThat(template.convertSendAndReceive(Q2, "bar")).isEqualTo("BAR");
		container.removeQueueNames(Q1, Q2, "junk");
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();
		assertThat(activeConsumerCount(container, 0)).isTrue();
		container.stop();
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();
		assertThat(activeConsumerCount(container, 0)).isTrue();
		assertThat(TestUtils.<MultiValueMap<?, ?>>getPropertyValue(container, "consumersByQueue")).isEmpty();
		template.stop();
		cf.destroy();
		executor.destroy();
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testQueueManagementQueueInstances() throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setThreadNamePrefix("client-");
		executor.afterPropertiesSet();
		cf.setExecutor(executor);
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setConsumersPerQueue(2);
		container.setMessageListener(new MessageListenerAdapter((ReplyingMessageListener<String, String>) in -> {
			if ("foo".equals(in) || "bar".equals(in)) {
				return in.toUpperCase();
			}
			else {
				return null;
			}
		}));
		container.setBeanName("qManage");
		container.setConsumerTagStrategy(new Tag());
		container.afterPropertiesSet();
		container.setQueues(new Queue(Q1));
		assertThat(container.getQueueNames()).isEqualTo(new String[] {Q1});
		container.start();
		container.addQueues(new Queue(Q2));
		assertThat(consumersOnQueue(Q1, 2)).isTrue();
		assertThat(consumersOnQueue(Q2, 2)).isTrue();
		RabbitTemplate template = new RabbitTemplate(cf);
		assertThat(template.convertSendAndReceive(Q1, "foo")).isEqualTo("FOO");
		assertThat(template.convertSendAndReceive(Q2, "bar")).isEqualTo("BAR");
		container.removeQueues(new Queue(Q1), new Queue(Q2), new Queue("junk"));
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();
		assertThat(activeConsumerCount(container, 0)).isTrue();
		container.stop();
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();
		assertThat(activeConsumerCount(container, 0)).isTrue();
		assertThat(TestUtils.<MultiValueMap<?, ?>>getPropertyValue(container, "consumersByQueue")).isEmpty();
		template.stop();
		cf.destroy();
		executor.destroy();
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testAddRemoveConsumers() throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setThreadNamePrefix("client-");
		executor.afterPropertiesSet();
		cf.setExecutor(executor);
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setQueueNames(Q1, Q2);
		container.setConsumersPerQueue(4);
		container.setMessageListener(new MessageListenerAdapter((ReplyingMessageListener<String, String>) in -> {
			if ("foo".equals(in) || "bar".equals(in)) {
				return in.toUpperCase();
			}
			else {
				return null;
			}
		}));
		container.setBeanName("qAddRemove");
		container.setConsumerTagStrategy(new Tag());
		container.afterPropertiesSet();
		container.start();
		RabbitTemplate template = new RabbitTemplate(cf);
		assertThat(template.convertSendAndReceive(Q1, "foo")).isEqualTo("FOO");
		assertThat(template.convertSendAndReceive(Q2, "bar")).isEqualTo("BAR");
		assertThat(consumersOnQueue(Q1, 4)).isTrue();
		assertThat(consumersOnQueue(Q2, 4)).isTrue();
		container.setConsumersPerQueue(1);
		assertThat(consumersOnQueue(Q1, 1)).isTrue();
		assertThat(consumersOnQueue(Q2, 1)).isTrue();
		container.setConsumersPerQueue(2);
		assertThat(consumersOnQueue(Q1, 2)).isTrue();
		assertThat(consumersOnQueue(Q2, 2)).isTrue();
		container.stop();
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();
		assertThat(activeConsumerCount(container, 0)).isTrue();
		assertThat(TestUtils.<MultiValueMap<?, ?>>getPropertyValue(container, "consumersByQueue")).isEmpty();
		template.stop();
		cf.destroy();
		executor.destroy();
	}

	@Test
	public void testEvents(BrokerRunningSupport brokerRunning) throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setQueueNames(EQ1, EQ2);
		final List<Long> times = new ArrayList<>();
		final CountDownLatch latch1 = new CountDownLatch(2);
		final CountDownLatch latch2 = new CountDownLatch(2);
		container.setApplicationEventPublisher(event -> {
			if (event instanceof ListenerContainerIdleEvent) {
				times.add(System.currentTimeMillis());
				latch1.countDown();
			}
			else if (event instanceof ListenerContainerConsumerTerminatedEvent) {
				latch2.countDown();
			}
		});
		container.setMessageListener(m -> {
		});
		container.setIdleEventInterval(50L);
		container.setBeanName("events");
		container.setConsumerTagStrategy(new Tag());
		container.afterPropertiesSet();
		container.start();
		assertThat(latch1.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(times.get(1) - times.get(0)).isGreaterThanOrEqualTo(50L);
		brokerRunning.deleteQueues(EQ1, EQ2);
		assertThat(latch2.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		cf.destroy();
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testErrorHandler(BrokerRunningSupport brokerRunning) throws Exception {
		brokerRunning.deleteQueues(Q1);
		Queue q1 = new Queue(Q1, true, false, false, new ArgumentBuilder()
				.put("x-dead-letter-exchange", "")
				.put("x-dead-letter-routing-key", DLQ1)
				.get());
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		RabbitAdmin rabbitAdmin = new RabbitAdmin(cf);
		rabbitAdmin.declareQueue(q1);
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setQueueNames(Q1);
		container.setConsumersPerQueue(2);
		final AtomicReference<Channel> channel = new AtomicReference<>();
		container.setMessageListener((ChannelAwareMessageListener) (m, c) -> {
			channel.set(c);
			throw new MessageConversionException("intended - should be wrapped in an AmqpRejectAndDontRequeueException");
		});
		container.setBeanName("errorHandler");
		container.setConsumerTagStrategy(new Tag());
		container.afterPropertiesSet();
		container.start();
		RabbitTemplate template = new RabbitTemplate(cf);
		template.convertAndSend(Q1, "foo");
		assertThat(template.receive(DLQ1, 10000)).isNotNull();
		container.stop();
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();
		assertThat(activeConsumerCount(container, 0)).isTrue();
		assertThat(TestUtils.<MultiValueMap<?, ?>>getPropertyValue(container, "consumersByQueue")).isEmpty();
		assertThat(channel.get().isOpen()).isFalse();
		cf.destroy();
	}

	@Test
	public void testContainerNotRecoveredAfterExhaustingRecoveryBackOff() throws Exception {
		ConnectionFactory mockCF = mock(ConnectionFactory.class);
		given(mockCF.createConnection()).willReturn(null).willThrow(new RuntimeException("intended - backOff test"));
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(mockCF);
		container.setQueueNames("foo");
		container.setRecoveryBackOff(new FixedBackOff(100, 3));
		container.setMissingQueuesFatal(false);
		container.setBeanName("backOff");
		container.setConsumerTagStrategy(new Tag());
		container.afterPropertiesSet();
		container.start();

		// Since backOff exhausting makes listenerContainer as invalid (calls stop()),
		// it is enough to check the listenerContainer activity
		await().until(() -> !container.isActive());
	}

	@Test
	public void testRecoverBrokerLoss() throws Exception {
		ConnectionFactory mockCF = mock(ConnectionFactory.class);
		Connection connection = mock(Connection.class);
		Channel channel = mock(Channel.class);
		given(connection.isOpen()).willReturn(true);
		given(mockCF.createConnection()).willReturn(connection);
		given(connection.createChannel(false)).willReturn(channel);
		given(channel.isOpen()).willReturn(true);
		final CountDownLatch latch1 = new CountDownLatch(1);
		final CountDownLatch latch2 = new CountDownLatch(2);
		ArgumentCaptor<Consumer> consumerCaptor = ArgumentCaptor.forClass(Consumer.class);
		final String tag = "tag";
		willAnswer(i -> {
			latch1.countDown();
			latch2.countDown();
			return tag;
		}).given(channel).basicConsume(eq("foo"), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
				anyMap(), consumerCaptor.capture());
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(mockCF);
		container.setQueueNames("foo");
		container.setBeanName("brokerLost");
		container.setConsumerTagStrategy(q -> "tag");
		container.setShutdownTimeout(1);
		container.setMonitorInterval(200);
		container.setFailedDeclarationRetryInterval(200);
		container.afterPropertiesSet();
		container.start();
		assertThat(latch1.await(10, TimeUnit.SECONDS)).isTrue();
		given(channel.isOpen()).willReturn(false);
		assertThat(latch2.await(10, TimeUnit.SECONDS)).isTrue();
		container.setShutdownTimeout(1);
		container.stop();
	}

	@Test
	public void testCancelConsumerBeforeConsumeOk() throws Exception {
		ConnectionFactory mockCF = mock(ConnectionFactory.class);
		Connection connection = mock(Connection.class);
		Channel channel = mock(Channel.class);
		given(connection.isOpen()).willReturn(true);
		given(mockCF.createConnection()).willReturn(connection);
		given(connection.createChannel(false)).willReturn(channel);
		given(channel.isOpen()).willReturn(true);
		final CountDownLatch latch1 = new CountDownLatch(1);
		final CountDownLatch latch2 = new CountDownLatch(1);
		ArgumentCaptor<Consumer> consumerCaptor = ArgumentCaptor.forClass(Consumer.class);
		final String tag = "tag";
		willAnswer(i -> {
			latch1.countDown();
			return tag;
		}).given(channel).basicConsume(eq("foo"), anyBoolean(), anyString(), anyBoolean(), anyBoolean(),
				anyMap(), consumerCaptor.capture());
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(mockCF);
		container.setQueueNames("foo");
		container.setBeanName("backOff");
		container.setConsumerTagStrategy(q -> "tag");
		container.setShutdownTimeout(1);
		container.afterPropertiesSet();
		container.start();
		assertThat(latch1.await(10, TimeUnit.SECONDS)).isTrue();
		Consumer consumer = consumerCaptor.getValue();
		ExecutorService exec = Executors.newSingleThreadExecutor();
		exec.execute(() -> {
			container.stop();
			latch2.countDown();
		});
		assertThat(latch2.await(10, TimeUnit.SECONDS)).isTrue();
		verify(channel).basicCancel(tag); // canceled properly even without consumeOk
		consumer.handleCancelOk(tag);
		exec.shutdownNow();
	}

	@Test
	public void testRecoverDeletedQueueAutoDeclare(BrokerRunningSupport brokerRunning) throws Exception {
		testRecoverDeletedQueueGuts(true, brokerRunning);
	}

	@Test
	public void testRecoverDeletedQueueNoAutoDeclare(BrokerRunningSupport brokerRunning) throws Exception {
		testRecoverDeletedQueueGuts(false, brokerRunning);
	}

	@SuppressWarnings("unchecked")
	private void testRecoverDeletedQueueGuts(boolean autoDeclare, BrokerRunningSupport brokerRunning) throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		GenericApplicationContext context = new GenericApplicationContext();
		RabbitAdmin rabbitAdmin = new RabbitAdmin(cf);
		if (autoDeclare) {
			context.getBeanFactory().registerSingleton("foo", new Queue(Q1));
		}
		else {
			rabbitAdmin.setRedeclareManualDeclarations(true);
			rabbitAdmin.declareQueue(new Queue(Q1));
		}
		rabbitAdmin.setApplicationContext(context);
		context.refresh();
		container.setApplicationContext(context);

		container.setAmqpAdmin(rabbitAdmin);
		container.setQueueNames(Q1, Q2);
		container.setConsumersPerQueue(2);
		container.setConsumersPerQueue(2);
		container.setMessageListener(m -> {
		});
		container.setFailedDeclarationRetryInterval(500);
		container.setBeanName("deleteQauto=" + autoDeclare);
		container.setConsumerTagStrategy(new Tag());
		container.afterPropertiesSet();
		container.start();
		assertThat(consumersOnQueue(Q1, 2)).isTrue();
		assertThat(consumersOnQueue(Q2, 2)).isTrue();
		assertThat(activeConsumerCount(container, 4)).isTrue();
		brokerRunning.deleteQueues(Q1);
		assertThat(consumersOnQueue(Q2, 2)).isTrue();
		assertThat(activeConsumerCount(container, 2)).isTrue();
		assertThat(restartConsumerCount(container, 2)).isTrue();
		assertThat(consumersOnQueue(Q1, 2)).isTrue();
		assertThat(consumersOnQueue(Q2, 2)).isTrue();
		assertThat(activeConsumerCount(container, 4)).isTrue();
		container.stop();
		assertThat(consumersOnQueue(Q1, 0)).isTrue();
		assertThat(consumersOnQueue(Q2, 0)).isTrue();
		assertThat(activeConsumerCount(container, 0)).isTrue();
		assertThat(TestUtils.<MultiValueMap<?, ?>>getPropertyValue(container, "consumersByQueue")).isEmpty();
		cf.destroy();
	}

	@Test
	public void testReplyToReleaseWithCancel() throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		DirectReplyToMessageListenerContainer container = new DirectReplyToMessageListenerContainer(cf);
		container.setBeanName("releaseCancel");
		final CountDownLatch consumeLatch = new CountDownLatch(1);
		final CountDownLatch releaseLatch = new CountDownLatch(1);
		container.setApplicationEventPublisher(e -> {
			if (e instanceof ListenerContainerConsumerTerminatedEvent) {
				releaseLatch.countDown();
			}
			else if (e instanceof ConsumeOkEvent) {
				consumeLatch.countDown();
			}
		});
		container.afterPropertiesSet();
		container.start();
		ChannelHolder channelHolder = container.getChannelHolder();
		assertThat(consumeLatch.await(10, TimeUnit.SECONDS)).isTrue();
		container.releaseConsumerFor(channelHolder, true, "foo");
		assertThat(releaseLatch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		cf.destroy();
	}

	@Test
	public void testReplyToConsumersReduced() throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		DirectReplyToMessageListenerContainer container = new DirectReplyToMessageListenerContainer(cf);
		container.setBeanName("reducing");
		container.setIdleEventInterval(100);
		CountDownLatch latch = new CountDownLatch(5);
		container.setApplicationEventPublisher(e -> {
			if (e instanceof ListenerContainerIdleEvent) {
				latch.countDown();
			}
		});
		container.afterPropertiesSet();
		container.start();
		ChannelHolder channelHolder1 = container.getChannelHolder();
		ChannelHolder channelHolder2 = container.getChannelHolder();
		assertThat(activeConsumerCount(container, 2)).isTrue();
		container.releaseConsumerFor(channelHolder2, false, null);
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(channelHolder1.getChannel().isOpen()).isTrue();
		container.releaseConsumerFor(channelHolder1, false, null);
		assertThat(activeConsumerCount(container, 0)).isTrue();
		container.stop();
		cf.destroy();
	}

	@Test
	public void testNonManagedContainerDoesntStartWhenConnectionFactoryDestroyed() throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		ApplicationContext context = mock(ApplicationContext.class);
		cf.setApplicationContext(context);

		cf.addConnectionListener(connection -> {
			cf.onApplicationEvent(new ContextClosedEvent(context));
			cf.destroy();
		});

		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setMessageListener(m -> {
		});
		container.setQueueNames(Q1);
		container.setBeanName("stopAfterDestroyBeforeStart");
		container.afterPropertiesSet();
		container.start();

		await().until(() -> !container.isActive());
	}

	@Test
	public void testNonManagedContainerStopsWhenConnectionFactoryDestroyed() throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		ApplicationContext context = mock(ApplicationContext.class);
		cf.setApplicationContext(context);
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		final CountDownLatch latch = new CountDownLatch(1);
		container.setMessageListener(m -> {
			latch.countDown();
		});
		container.setQueueNames(Q1);
		container.setBeanName("stopAfterDestroy");
		container.setIdleEventInterval(500);
		container.setFailedDeclarationRetryInterval(500);
		container.afterPropertiesSet();
		container.start();
		new RabbitTemplate(cf).convertAndSend(Q1, "foo");
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		cf.onApplicationEvent(new ContextClosedEvent(context));
		cf.destroy();
		await().until(() -> !container.isActive());
	}

	@Test
	public void testDeferredAcks() throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		final CountDownLatch latch = new CountDownLatch(2);
		container.setMessageListener(m -> {
			latch.countDown();
		});
		container.setQueueNames(Q1);
		container.setBeanName("deferredAcks");
		container.setMessagesPerAck(2);
		container.afterPropertiesSet();
		container.start();
		RabbitTemplate rabbitTemplate = new RabbitTemplate(cf);
		rabbitTemplate.convertAndSend(Q1, "foo");
		rabbitTemplate.convertAndSend(Q1, "bar");
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		cf.destroy();
	}

	@Test
	void missingQueueOnStart() throws InterruptedException {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		RabbitAdmin admin = new RabbitAdmin(cf);
		admin.deleteQueue(MISSING);
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setQueueNames(MISSING);
		container.setBeanName("missingQOnStart");
		final CountDownLatch latch = new CountDownLatch(1);
		container.setApplicationEventPublisher(event -> {
			if (event instanceof MissingQueueEvent) {
				admin.declareQueue(new Queue(MISSING));
			}
			else if (event instanceof AsyncConsumerStartedEvent) {
				latch.countDown();
			}
		});
		container.setMonitorInterval(500);
		container.setFailedDeclarationRetryInterval(500);
		container.afterPropertiesSet();
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		admin.deleteQueue(MISSING);
		cf.destroy();
	}

	@Test
	void consumersPerQueueCanBeChangedWhileQueueIsMissing() {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		RabbitAdmin admin = new RabbitAdmin(cf);
		admin.deleteQueue(MISSING);
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setQueueNames(MISSING);
		container.setBeanName("consumersPerQueueWhileMissing");
		container.setMonitorInterval(500);
		container.setFailedDeclarationRetryInterval(500);
		container.afterPropertiesSet();
		container.start();
		try {
			CompletableFuture<Void> adjustment = CompletableFuture.runAsync(() -> container.setConsumersPerQueue(2));

			assertThat(adjustment).succeedsWithin(Duration.ofSeconds(10));

			admin.declareQueue(new Queue(MISSING));
			await().until(() -> admin.getQueueInfo(MISSING),
					info -> info != null && info.getConsumerCount() == 2);
		}
		finally {
			// Lets a call that does not return finish.
			admin.declareQueue(new Queue(MISSING));
			container.stop();
			admin.deleteQueue(MISSING);
			cf.destroy();
		}
	}

	@Test
	void failedConsumersPerQueueChangeKeepsPendingRestarts() {
		String firstQueue = MISSING + ".first";
		String secondQueue = MISSING + ".second";
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		RabbitAdmin admin = new RabbitAdmin(cf);
		admin.deleteQueue(firstQueue);
		admin.deleteQueue(secondQueue);
		AtomicBoolean connectionFails = new AtomicBoolean();
		ConnectionFactory failingCf = mock(ConnectionFactory.class, AdditionalAnswers.delegatesTo(cf));
		willAnswer(invocation -> {
			if (connectionFails.get()) {
				throw new AmqpConnectException(new IOException("connection refused"));
			}
			return cf.createConnection();
		}).given(failingCf).createConnection();
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(failingCf);
		container.setQueueNames(firstQueue, secondQueue);
		container.setBeanName("failedConsumersPerQueueChange");
		container.setMonitorInterval(500);
		container.setFailedDeclarationRetryInterval(500);
		container.afterPropertiesSet();
		container.start();
		try {
			// A connection failure during the start would retry while holding the consumers lock.
			await().until(() -> TestUtils.<Boolean>getPropertyValue(container, "started"));
			connectionFails.set(true);
			assertThatExceptionOfType(AmqpConnectException.class)
					.isThrownBy(() -> container.setConsumersPerQueue(2));
			connectionFails.set(false);

			admin.declareQueue(new Queue(firstQueue));
			admin.declareQueue(new Queue(secondQueue));
			await().until(() -> consumerCount(admin, firstQueue) == 1 && consumerCount(admin, secondQueue) == 1);
		}
		finally {
			container.stop();
			admin.deleteQueue(firstQueue);
			admin.deleteQueue(secondQueue);
			cf.destroy();
		}
	}

	@Test
	void forceStoppedConsumerIsNotRestartedAfterNextStart() {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		RabbitAdmin admin = new RabbitAdmin(cf);
		String queue = "forceStop.DirectMessageListenerContainerIntegrationTests";
		admin.declareQueue(new Queue(queue));
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setQueueNames(queue);
		container.setBeanName("forceStopRestart");
		container.setForceStop(true);
		container.setShutdownTimeout(500);
		container.setMonitorInterval(250);
		container.setFailedDeclarationRetryInterval(500);
		container.setMessageListener(message -> { });
		container.afterPropertiesSet();
		container.start();
		try {
			await().until(() -> consumerCount(admin, queue) == 1);
			// The idle consumer is closed when the shutdown timeout expires
			container.stop();
			container.start();

			await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10))
					.until(() -> consumerCount(admin, queue) == 1);
		}
		finally {
			container.stop();
			admin.deleteQueue(queue);
			cf.destroy();
		}
	}

	private static int consumerCount(RabbitAdmin admin, String queue) {
		QueueInformation info = admin.getQueueInfo(queue);
		return info != null ? info.getConsumerCount() : -1;
	}

	@Test
	public void testMessageAckListenerWithSuccessfulAck() throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		final AtomicInteger calledTimes = new AtomicInteger();
		final AtomicReference<Long> ackDeliveryTag = new AtomicReference<>();
		final AtomicReference<Boolean> ackSuccess = new AtomicReference<>();
		final AtomicReference<Throwable> ackCause = new AtomicReference<>();
		final CountDownLatch latch = new CountDownLatch(1);
		container.setQueueNames(Q1);
		container.setMessageListener(new MessageListener() {

			@Override
			public void onMessage(Message message) {
			}
		});
		container.setMessageAckListener((success, deliveryTag, cause) -> {
			calledTimes.incrementAndGet();
			ackDeliveryTag.set(deliveryTag);
			ackSuccess.set(success);
			ackCause.set(cause);
			latch.countDown();
		});
		container.start();
		RabbitTemplate rabbitTemplate = new RabbitTemplate(cf);
		final int messageCount = 5;
		for (int i = 0; i < messageCount; i++) {
			rabbitTemplate.convertAndSend(Q1, "foo");
		}
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		assertThat(calledTimes.get()).isEqualTo(messageCount);
		assertThat(ackSuccess.get()).isTrue();
		assertThat(ackCause.get()).isNull();
		assertThat(ackDeliveryTag.get()).isEqualTo(messageCount);
	}

	@Test
	public void testMessageAckListenerWithFailedAck() throws Exception {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		final AtomicReference<Boolean> called = new AtomicReference<>();
		final AtomicReference<Long> ackDeliveryTag = new AtomicReference<>();
		final AtomicReference<Boolean> ackSuccess = new AtomicReference<>();
		final AtomicReference<Throwable> ackCause = new AtomicReference<>();
		final CountDownLatch latch = new CountDownLatch(1);
		container.setQueueNames(Q1);
		container.setMessageListener(new MessageListener() {

			@Override
			public void onMessage(Message message) {
				cf.resetConnection();
			}
		});
		container.setMessageAckListener((success, deliveryTag, cause) -> {
			called.set(true);
			ackDeliveryTag.set(deliveryTag);
			ackSuccess.set(success);
			ackCause.set(cause);
			latch.countDown();
		});
		container.start();
		new RabbitTemplate(cf).convertAndSend(Q1, "foo");
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		assertThat(called.get()).isTrue();
		assertThat(ackSuccess.get()).isFalse();
		assertThat(ackCause.get().getMessage()).isEqualTo("Channel closed; cannot ack/nack");
		assertThat(ackDeliveryTag.get()).isEqualTo(1);
	}

	@Test
	void forceStop() throws InterruptedException {
		CountDownLatch latch1 = new CountDownLatch(1);
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		container.setMessageListener((ChannelAwareMessageListener) (msg, chan) -> {
			latch1.await(10, TimeUnit.SECONDS);
		});
		RabbitTemplate template = new RabbitTemplate(cf);
		try {
			container.setQueueNames(Q3);
			container.setForceStop(true);
			container.setShutdownTimeout(20_000L);
			template.convertAndSend(Q3, "one");
			template.convertAndSend(Q3, "two");
			template.convertAndSend(Q3, "three");
			template.convertAndSend(Q3, "four");
			template.convertAndSend(Q3, "five");
			await().untilAsserted(() -> {
				QueueInformation queueInfo = admin.getQueueInfo(Q3);
				assertThat(queueInfo)
						.extracting(QueueInformation::getMessageCount)
						.isEqualTo(5L);
			});
			container.start();
			await().untilAsserted(() -> {
				QueueInformation queueInfo = admin.getQueueInfo(Q3);
				assertThat(queueInfo).isNotNull();
				assertThat(queueInfo.getMessageCount()).isEqualTo(0);
			});
			CountDownLatch latch2 = new CountDownLatch(1);
			long t1 = System.currentTimeMillis();
			container.stop(latch2::countDown);
			latch1.countDown();
			assertThat(System.currentTimeMillis() - t1).isLessThan(5_000L);
			await().untilAsserted(() -> {
				QueueInformation queueInfo = admin.getQueueInfo(Q3);
				assertThat(queueInfo).isNotNull();
				assertThat(queueInfo.getMessageCount()).isEqualTo(4);
			});
			assertThat(latch2.await(10, TimeUnit.SECONDS)).isTrue();
			assertThat(container.isActive()).isFalse();
			assertThat(container.isRunning()).isFalse();
		}
		finally {
			container.stop();
		}
	}

	@Test
	void monitorDoesNotCloseChannelWithRepeatedAck() {
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		List<ShutdownSignalException> channelErrors = new CopyOnWriteArrayList<>();
		cf.addChannelListener(new ChannelListener() {

			@Override
			public void onCreate(Channel channel, boolean transactional) {
			}

			@Override
			public void onShutDown(ShutdownSignalException signal) {
				if (!signal.isInitiatedByApplication()) {
					channelErrors.add(signal);
				}
			}

		});
		AtomicInteger monitorRuns = new AtomicInteger();
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf) {

			@Override
			protected void processMonitorTask() {
				monitorRuns.incrementAndGet();
			}

		};
		container.setQueueNames(Q1);
		container.setMessagesPerAck(2);
		container.setMonitorInterval(10);
		container.setMessageListener(message -> {
		});
		List<Long> ackedTags = new CopyOnWriteArrayList<>();
		AtomicBoolean ackFailed = new AtomicBoolean();
		container.setMessageAckListener((success, deliveryTag, cause) -> {
			if (!success) {
				ackFailed.set(true);
			}
			ackedTags.add(deliveryTag);
			if (ackedTags.size() == 1) {
				// keep this ack in progress until the monitor has checked the consumer
				int runs = monitorRuns.get();
				await().until(() -> monitorRuns.get() >= runs + 2);
			}
		});
		container.start();
		try {
			RabbitTemplate rabbitTemplate = new RabbitTemplate(cf);
			for (int i = 0; i < 4; i++) {
				rabbitTemplate.convertAndSend(Q1, "test");
			}
			await().until(() -> ackedTags.size() >= 2);
		}
		finally {
			container.stop();
			cf.destroy();
		}
		assertThat(ackedTags).containsExactly(2L, 4L);
		assertThat(ackFailed).isFalse();
		assertThat(channelErrors).isEmpty();
	}

	@Test
	public void testMessageAckListenerWithBatchAck() throws Exception {
		final AtomicInteger calledTimes = new AtomicInteger();
		final AtomicReference<Long> ackDeliveryTag = new AtomicReference<>();
		final AtomicReference<Boolean> ackSuccess = new AtomicReference<>();
		final AtomicReference<Throwable> ackCause = new AtomicReference<>();
		CachingConnectionFactory cf = new CachingConnectionFactory("localhost");
		DirectMessageListenerContainer container = new DirectMessageListenerContainer(cf);
		final int messageCount = 5;
		final CountDownLatch latch = new CountDownLatch(1);
		container.setQueueNames(Q1);
		container.setMessagesPerAck(messageCount);
		container.setMessageListener(message -> {
		});
		container.setMessageAckListener((success, deliveryTag, cause) -> {
			calledTimes.incrementAndGet();
			ackDeliveryTag.set(deliveryTag);
			ackSuccess.set(success);
			ackCause.set(cause);
			latch.countDown();
		});
		container.start();
		RabbitTemplate rabbitTemplate = new RabbitTemplate(cf);
		for (int i = 0; i < messageCount; i++) {
			rabbitTemplate.convertAndSend(Q1, "foo");
		}
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		assertThat(calledTimes.get()).isEqualTo(1);
		assertThat(ackSuccess.get()).isTrue();
		assertThat(ackCause.get()).isNull();
		assertThat(ackDeliveryTag.get()).isEqualTo(messageCount);
	}

	public static Stream<Arguments> networkProblems() {
		java.util.function.Consumer<RabbitMQProxy> suspendMethod = RabbitMQProxy::suspend;
		java.util.function.Consumer<RabbitMQProxy> resumeMethod = RabbitMQProxy::resume;
		java.util.function.Consumer<RabbitMQProxy> closeMethod = RabbitMQProxy::close;
		java.util.function.Consumer<RabbitMQProxy> startMethod = p -> {
			try {
				p.start();
			}
			catch (IOException e) {
				throw new RuntimeException("Unexpected exception on proxy start", e);
			}
		};

		return Stream.of(
				Arguments.of(
						Named.named("Bidirectional packet loss", suspendMethod),
						Named.named("Packets reach destination", resumeMethod)
				),
				Arguments.of(
						Named.named("Connection closed by server", closeMethod),
						Named.named("Connection is available", startMethod)
				)
		);
	}

	private static boolean consumersOnQueue(String queue, int expected) {
		await().with().pollDelay(Duration.ZERO).atMost(Duration.ofSeconds(60))
				.until(() -> admin.getQueueProperties(queue),
						props -> props != null && props.get(RabbitAdmin.QUEUE_CONSUMER_COUNT).equals(expected));
		return true;
	}

	private static boolean activeConsumerCount(AbstractMessageListenerContainer container, int expected) {
		List<?> consumers = TestUtils.getPropertyValue(container, "consumers");
		await().with().pollDelay(Duration.ZERO).atMost(Duration.ofSeconds(60))
				.until(() -> consumers.size() == expected);
		return true;
	}

	private static boolean restartConsumerCount(AbstractMessageListenerContainer container, int expected) {
		Set<?> consumers = TestUtils.getPropertyValue(container, "consumersToRestart");
		await().with().pollDelay(Duration.ZERO).atMost(Duration.ofSeconds(60))
				.until(() -> consumers.size() == expected);
		return true;
	}

	private static boolean lastRestartAttemptUpdates(AbstractMessageListenerContainer container, int times) {
		AtomicLong lastValue = new AtomicLong(TestUtils.<Long>getPropertyValue(container, "lastRestartAttempt"));
		AtomicLong counter = new AtomicLong(0);
		await().with().pollDelay(Duration.ZERO)
				.atMost(Duration.ofSeconds(60))
				.until(() -> {
					if (counter.get() >= times) {
						return true;
					}
					Long currentValue = TestUtils.getPropertyValue(container, "lastRestartAttempt");
					if (currentValue > lastValue.get()) {
						lastValue.set(currentValue);
						counter.addAndGet(1);
					}
					return false;
				});
		return true;
	}

	private record RecoveryTestPrerequisites(
			RabbitMQProxy rabbitMqProxy,
			ThreadPoolTaskExecutor executor,
			CachingConnectionFactory cf,
			DirectMessageListenerContainer container,
			AtomicReference<String> expectedMessage,
			ThreadPoolTaskExecutor templateExecutor,
			RabbitTemplate template
	) {

	}

	public class Tag implements ConsumerTagStrategy {

		private volatile int n;

		@Override
		public String createConsumerTag(String queue) {
			return queue + "/" + DirectMessageListenerContainerIntegrationTests.this.testName + n++;
		}

	}

}
