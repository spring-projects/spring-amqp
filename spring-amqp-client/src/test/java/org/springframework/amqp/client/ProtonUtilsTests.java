/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.client;

import java.time.Instant;
import java.util.Date;

import org.apache.qpid.protonj2.client.Message;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.amqp.core.MessageProperties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author WooSeung Kim
 * @author Tanishq Choudhary
 * @author Yingzi Zhang
 *
 * @since 4.1.4
 */
class ProtonUtilsTests {

	@Test
	void expirationIsNotMappedWithoutHeader() {
		Message<byte[]> message = Message.create(new byte[0]);
		assertThat(ProtonUtils.fromProtonMessage(message).getMessageProperties().getExpiration()).isNull();
	}

	@Test
	void expirationIsMappedFromZeroTimeToLive() throws Exception {
		Message<byte[]> message = Message.create(new byte[0]).timeToLive(0);
		assertThat(ProtonUtils.fromProtonMessage(message).getMessageProperties().getExpiration()).isEqualTo("0");
	}

	@Test
	void deliveryTimeIsMappedToMessageAnnotation() throws Exception {
		Instant deliveryTime = Instant.ofEpochMilli(1_800_000_000_123L);
		MessageProperties messageProperties = new MessageProperties();
		messageProperties.setDeliveryTime(deliveryTime);
		messageProperties.setHeader("customHeader", "customValue");

		Message<?> protonMessage = ProtonUtils.toProtonMessage(
				new org.springframework.amqp.core.Message("payload".getBytes(), messageProperties));

		assertThat(protonMessage.annotation(MessageProperties.DELIVERY_TIME)).isEqualTo(deliveryTime.toEpochMilli());
		assertThat(protonMessage.property(MessageProperties.DELIVERY_TIME)).isNull();
		assertThat(protonMessage.property("customHeader")).isEqualTo("customValue");
	}

	@Test
	void deliveryTimeAnnotationIsNotSetWhenDeliveryTimeIsCleared() throws Exception {
		MessageProperties messageProperties = new MessageProperties();
		messageProperties.setDeliveryTime(1_800_000_000_123L);
		messageProperties.setDeliveryTime(null);

		Message<?> protonMessage = ProtonUtils.toProtonMessage(
				new org.springframework.amqp.core.Message("payload".getBytes(), messageProperties));

		assertThat(protonMessage.hasAnnotation(MessageProperties.DELIVERY_TIME)).isFalse();
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	void deliveryTimeAnnotationTakesPrecedenceOverApplicationProperty(boolean timestamp) throws Exception {
		long deliveryTime = 1_800_000_000_000L;
		Message<byte[]> message = Message.create(new byte[0])
				.annotation(MessageProperties.DELIVERY_TIME, timestamp ? new Date(deliveryTime) : deliveryTime)
				.property(MessageProperties.DELIVERY_TIME, 1_700_000_000_000L);

		assertThat(ProtonUtils.fromProtonMessage(message).getMessageProperties().getDeliveryTimeEpochMillis())
				.isEqualTo(deliveryTime);
	}

}
