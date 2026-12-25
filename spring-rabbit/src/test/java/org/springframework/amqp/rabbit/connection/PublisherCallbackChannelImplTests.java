/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbit.connection;

import java.util.Collections;
import java.util.concurrent.ExecutorService;

import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Tests for {@link PublisherCallbackChannelImpl}.
 *
 * @author Avi Singh
 * @since 4.2.2
 */
class PublisherCallbackChannelImplTests {

	@Test
	void exchangeBindNoWaitDelegatesToNoWait() throws Exception {
		Channel delegate = mock(Channel.class);
		try (PublisherCallbackChannelImpl channel =
				new PublisherCallbackChannelImpl(delegate, mock(ExecutorService.class))) {
			channel.exchangeBindNoWait("destination", "source", "routingKey", Collections.emptyMap());
		}

		verify(delegate).exchangeBindNoWait("destination", "source", "routingKey", Collections.emptyMap());
		verify(delegate, never()).exchangeBind("destination", "source", "routingKey", Collections.emptyMap());
	}

}
