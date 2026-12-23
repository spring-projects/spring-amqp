/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.client;

import org.apache.qpid.protonj2.client.Message;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author WooSeung Kim
 * @author Tanishq Choudhary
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

}
