/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.rabbit.stream.support.converter;

import java.time.Instant;
import java.util.Date;

import com.rabbitmq.stream.MessageHandler.Context;
import com.rabbitmq.stream.Properties;
import com.rabbitmq.stream.codec.QpidProtonCodec;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.rabbit.stream.support.StreamMessageProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.withinPercentage;
import static org.mockito.Mockito.mock;

/**
 * @author Gary Russell
 * @author Artem Bilan
 * @author Kanaiya Thacker
 *
 * @since 2.4
 *
 */
public class DefaultStreamMessageConverterTests {

	@Test
	void toAndFrom() {
		StreamMessageProperties smp = new StreamMessageProperties(mock(Context.class));
		smp.setMessageId("test");
		smp.setUserId("user");
		smp.setTo("to");
		smp.setSubject("subject");
		smp.setReplyTo("replyTo");
		smp.setCorrelationId("correlation");
		smp.setContentType("application/json");
		smp.setContentEncoding("UTF-8");
		smp.setExpiration("42");
		smp.setCreationTime(System.currentTimeMillis());
		smp.setGroupId("groupId");
		smp.setGroupSequence(44L);
		smp.setReplyToGroupId("replyGroupId");
		smp.setHeader("foo", "bar");
		DefaultStreamMessageConverter converter = new DefaultStreamMessageConverter();
		Message msg = new Message("foo".getBytes(), smp);
		com.rabbitmq.stream.Message streamMessage = converter.fromMessage(msg);
		Properties props = streamMessage.getProperties();
		assertThat(props.getMessageIdAsString()).isEqualTo("test");
		assertThat(props.getUserId()).isEqualTo("user".getBytes());
		assertThat(props.getTo()).isEqualTo("to");
		assertThat(props.getSubject()).isEqualTo("subject");
		assertThat(props.getReplyTo()).isEqualTo("replyTo");
		assertThat(props.getCorrelationIdAsString()).isEqualTo("correlation");
		assertThat(props.getContentType()).isEqualTo("application/json");
		assertThat(props.getContentEncoding()).isEqualTo("UTF-8");
		assertThat(props.getAbsoluteExpiryTime()).isCloseTo(System.currentTimeMillis() + 42, withinPercentage(5));
		assertThat(props.getCreationTime()).isCloseTo(System.currentTimeMillis(), withinPercentage(5));
		assertThat(props.getGroupId()).isEqualTo("groupId");
		assertThat(props.getGroupSequence()).isEqualTo(44L);
		assertThat(props.getReplyToGroupId()).isEqualTo("replyGroupId");
		assertThat(streamMessage.getApplicationProperties().get("foo")).isEqualTo("bar");

		StreamMessageProperties smp2 = new StreamMessageProperties(mock(Context.class));
		msg = converter.toMessage(streamMessage, smp2);
		assertThat(msg.getMessageProperties()).isSameAs(smp2);
		assertThat(smp2).isEqualTo(smp);
	}

	@Test
	void booleanHeaderIsMapped() {
		assertThat(applicationProperty(true)).isEqualTo(true);
	}

	@Test
	void dateHeaderIsMappedToTimestamp() {
		Date date = new Date(1_800_000_000_123L);
		assertThat(applicationProperty(date)).isEqualTo(date.getTime());
	}

	@Test
	void unsupportedHeaderValuesAreMappedToStrings() {
		Instant instant = Instant.ofEpochMilli(1_800_000_000_123L);
		assertThat(applicationProperty(instant)).isEqualTo(instant.toString());
		assertThat(applicationProperty(MessageDeliveryMode.PERSISTENT)).isEqualTo("PERSISTENT");
		assertThat(applicationProperty(String.class)).isEqualTo("java.lang.String");
	}

	@Test
	void nullHeaderIsSkipped() {
		assertThat(applicationProperty(null)).isNull();
	}

	private static @Nullable Object applicationProperty(@Nullable Object headerValue) {
		StreamMessageProperties properties = new StreamMessageProperties();
		properties.setHeader("header", headerValue);
		return new DefaultStreamMessageConverter(new QpidProtonCodec())
				.fromMessage(new Message("body".getBytes(), properties))
				.getApplicationProperties()
				.get("header");
	}

}
