/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbit.connection;

import java.io.IOException;
import java.util.Collections;

import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * @author Maksym Veselov
 *
 * @since 4.1.5
 */
class PublisherCallbackChannelImplTests {

	@Test
	void exchangeBindNoWaitDelegatesToNoWait() throws IOException {
		Channel delegate = mock();
		PublisherCallbackChannelImpl channel = new PublisherCallbackChannelImpl(delegate, mock());
		channel.exchangeBindNoWait("destination", "source", "routingKey", Collections.emptyMap());
		verify(delegate).exchangeBindNoWait("destination", "source", "routingKey", Collections.emptyMap());
		verify(delegate, never()).exchangeBind("destination", "source", "routingKey", Collections.emptyMap());
	}

}
