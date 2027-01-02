/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbitmq.client;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.qpid.protonj2.types.Symbol;
import org.jspecify.annotations.Nullable;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.utils.JavaUtils;
import org.springframework.util.ObjectUtils;
import org.springframework.util.StringUtils;

/**
 * The utilities for RabbitMQ AMQP 1.0 protocol API.
 */
public final class RabbitAmqpUtils {

	private static final long NO_TTL = 0xFFFF_FFFFL;

	/**
	 * Convert {@link com.rabbitmq.client.amqp.Message} into {@link Message}.
	 * A delivery time annotation takes precedence over the corresponding application property.
	 * @param amqpMessage the {@link com.rabbitmq.client.amqp.Message} convert from.
	 * @param context the {@link Consumer.Context} for manual message settlement.
	 * @param queueName the queue name to be consumed.
	 * @return the {@link Message} mapped from a {@link com.rabbitmq.client.amqp.Message}.
	 */
	@SuppressWarnings("unchecked")
	public static Message fromAmqpMessage(com.rabbitmq.client.amqp.Message amqpMessage,
			Consumer.@Nullable Context context,
			@Nullable String queueName) {

		MessageProperties messageProperties = new MessageProperties();

		JavaUtils.INSTANCE
				.acceptIfNotNull(amqpMessage.messageId(),
						(messageId) -> messageProperties.setMessageId(messageId.toString()))
				.acceptIfNotNull(amqpMessage.userId(),
						(usr) -> messageProperties.setUserId(new String(usr, StandardCharsets.UTF_8)))
				.acceptIfNotNull(amqpMessage.correlationId(),
						(correlationId) -> messageProperties.setCorrelationId(correlationId.toString()))
				.acceptIfNotNull(amqpMessage.contentType(), messageProperties::setContentType)
				.acceptIfNotNull(amqpMessage.contentEncoding(), messageProperties::setContentEncoding)
				.acceptIfNotNull(amqpMessage.replyTo(), messageProperties::setReplyTo)
				.acceptIfNotNull(amqpMessage.annotation("x-exchange"),
						(exchange) -> messageProperties.setReceivedExchange(exchange.toString()))
				.acceptIfNotNull(amqpMessage.annotation("x-routing-key"),
						(routingKey) -> messageProperties.setReceivedRoutingKey(routingKey.toString()))
				.acceptIfHasText(queueName, messageProperties::setConsumerQueue);

		amqpMessage.forEachAnnotation((key, value) -> {

			if (key.startsWith("x-first-death-") || key.startsWith("x-last-death-")) {
				messageProperties.setHeader(key, value);
			}

			if (key.equals("x-opt-deaths")
					&& !ObjectUtils.isEmpty((Map<Symbol, ?>[]) value)) {

				List<Map<String, ?>> messagePropertiesXDeathHeader = new ArrayList<>();
				for (Map<Symbol, ?> xDeath : (Map<Symbol, ?>[]) value) {

					Map<String, ?> messagePropertiesXDeathMap = xDeath.entrySet().stream()
							.collect(Collectors.toUnmodifiableMap(
									e -> e.getKey().toString(),
									Map.Entry::getValue));
					messagePropertiesXDeathHeader.add(messagePropertiesXDeathMap);
				}
				messageProperties.setHeader(MessageProperties.X_DEATH, messagePropertiesXDeathHeader);
			}

		});

		messageProperties.setPriority(Byte.valueOf(amqpMessage.priority()).intValue());
		messageProperties.setDeliveryMode(amqpMessage.durable()
				? MessageDeliveryMode.PERSISTENT
				: MessageDeliveryMode.NON_PERSISTENT);

		long creationTime = amqpMessage.creationTime();
		if (creationTime <= 0) {
			creationTime = System.currentTimeMillis();
		}
		messageProperties.setTimestamp(new Date(creationTime));

		long ttl = amqpMessage.ttl().toMillis();
		if (ttl != NO_TTL) {
			messageProperties.setExpiration(Long.toString(ttl));
		}

		amqpMessage.forEachProperty(messageProperties::setHeader);
		Object deliveryTime = amqpMessage.annotation(MessageProperties.DELIVERY_TIME);
		if (deliveryTime instanceof Long epochMillis) {
			messageProperties.setDeliveryTime(epochMillis);
		}
		else if (deliveryTime instanceof Date timestamp) {
			messageProperties.setDeliveryTime(timestamp.getTime());
		}

		if (context != null) {
			messageProperties.setAmqpAcknowledgment((status) -> {
				switch (status) {
					case ACCEPT -> context.accept();
					case REJECT -> context.discard();
					case REQUEUE -> context.requeue();
				}
			});
		}

		return new Message(amqpMessage.body(), messageProperties);
	}

	/**
	 * Convert {@link Message} into {@link com.rabbitmq.client.amqp.Message}.
	 * The {@link MessageProperties#getReplyTo()} is set into {@link com.rabbitmq.client.amqp.Message#replyTo(String)}.
	 * The {@link com.rabbitmq.client.amqp.Message#correlationId(long)} is set to
	 * {@link MessageProperties#getCorrelationId()} if present, or to {@link MessageProperties#getMessageId()}.
	 * The {@link MessageProperties#DELIVERY_TIME} header is set as a message annotation.
	 * A header value of a type that has no application property setter is set as its
	 * {@code toString()}, and a {@link Class} as its name.
	 * @param message the {@link Message} convert from.
	 * @param amqpMessage the {@link com.rabbitmq.client.amqp.Message} convert into.
	 */
	public static void toAmqpMessage(Message message, com.rabbitmq.client.amqp.Message amqpMessage) {
		MessageProperties messageProperties = message.getMessageProperties();

		amqpMessage
				.body(message.getBody())
				.contentEncoding(messageProperties.getContentEncoding())
				.contentType(messageProperties.getContentType())
				.messageId(messageProperties.getMessageId())
				.priority(messageProperties.getPriority().byteValue())
				.durable(MessageDeliveryMode.PERSISTENT.equals(messageProperties.getDeliveryMode()));

		Map<String, @Nullable Object> headers = messageProperties.getHeaders();
		headers.forEach((key, val) -> mapProp(key, val, amqpMessage));

		JavaUtils.INSTANCE
				.acceptOrElseIfNotNull(messageProperties.getCorrelationId(),
						messageProperties.getMessageId(), amqpMessage::correlationId)
				.acceptOrElseIfNotNull(messageProperties.getTimestamp(),
						new Date(), (timestamp) -> amqpMessage.creationTime(timestamp.getTime()))
				.acceptIfNotNull(messageProperties.getUserId(),
						(userId) -> amqpMessage.userId(userId.getBytes(StandardCharsets.UTF_8)))
				.acceptIfNotNull(messageProperties.getReplyTo(), amqpMessage::replyTo);

		String expiration = messageProperties.getExpiration();
		if (StringUtils.hasText(expiration)) {
			amqpMessage.ttl(Duration.ofMillis(Long.parseLong(expiration)));
		}
	}

	private static void mapProp(String key, @Nullable Object val, com.rabbitmq.client.amqp.Message amqpMessage) {
		if (val == null) {
			return;
		}
		if (MessageProperties.DELIVERY_TIME.equals(key)) {
			amqpMessage.annotation(key, val);
		}
		else if (val instanceof String string) {
			amqpMessage.property(key, string);
		}
		else if (val instanceof Long longValue) {
			amqpMessage.property(key, longValue);
		}
		else if (val instanceof Integer intValue) {
			amqpMessage.property(key, intValue);
		}
		else if (val instanceof Short shortValue) {
			amqpMessage.property(key, shortValue);
		}
		else if (val instanceof Byte byteValue) {
			amqpMessage.property(key, byteValue);
		}
		else if (val instanceof Double doubleValue) {
			amqpMessage.property(key, doubleValue);
		}
		else if (val instanceof Float floatValue) {
			amqpMessage.property(key, floatValue);
		}
		else if (val instanceof Character character) {
			amqpMessage.property(key, character);
		}
		else if (val instanceof UUID uuid) {
			amqpMessage.property(key, uuid);
		}
		else if (val instanceof byte[] bytes) {
			amqpMessage.property(key, bytes);
		}
		else if (val instanceof Boolean booleanValue) {
			amqpMessage.property(key, booleanValue);
		}
		else if (val instanceof Date date) {
			amqpMessage.propertyTimestamp(key, date.getTime());
		}
		else if (val instanceof Class<?> clazz) {
			amqpMessage.property(key, clazz.getName());
		}
		else {
			amqpMessage.property(key, val.toString());
		}
	}

	private RabbitAmqpUtils() {
	}

}
