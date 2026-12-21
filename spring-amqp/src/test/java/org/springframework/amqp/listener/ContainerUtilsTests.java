/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.listener;

import java.time.Duration;

import org.apache.commons.logging.Log;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.ImmediateRequeueAmqpException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * @author Gary Russell
 * @author Artem Bilan
 * @author Yingzi Zhang
 *
 * @since 4.1
 *
 */
public class ContainerUtilsTests {

	@Test
	void testMustRequeue() {
		assertThat(ContainerUtils.shouldRequeue(false,
				new ListenerExecutionFailedException("", new ImmediateRequeueAmqpException("requeue")),
				mock(Log.class)))
				.isTrue();
	}

	@Test
	void testMustNotRequeue() {
		assertThat(ContainerUtils.shouldRequeue(true,
				new ListenerExecutionFailedException("", new AmqpRejectAndDontRequeueException("no requeue")),
				mock(Log.class)))
				.isFalse();
	}

	@Test
	void circularCauseChainFallsBackToDefaults() {
		RuntimeException outer = new RuntimeException("outer");
		RuntimeException inner = new RuntimeException("inner", outer);
		outer.initCause(inner);
		ListenerExecutionFailedException exception = new ListenerExecutionFailedException("test", outer);
		Assertions.assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
			assertThat(ContainerUtils.shouldRequeue(true, exception, mock(Log.class))).isTrue();
			assertThat(ContainerUtils.isRejectManual(exception)).isFalse();
			assertThat(ContainerUtils.isImmediateAcknowledge(exception)).isFalse();
			assertThat(ContainerUtils.isAmqpReject(exception)).isFalse();
		});
	}

}
