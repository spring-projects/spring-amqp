/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.rabbit.support;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.LongString;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;

import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.util.Assert;
import org.springframework.util.CollectionUtils;
import org.springframework.util.StringUtils;

/**
 * Default implementation of the {@link MessagePropertiesConverter} strategy.
 *
 * @author Mark Fisher
 * @author Gary Russell
 * @author Soeren Unruh
 * @author Raylax Grey
 * @author Artem Bilan
 * @author Ngoc Nhan
 * @author Johan Kaving
 * @author Raul Avila
 * @author WooSeung Kim
 *
 * @since 1.0
 */
public class DefaultMessagePropertiesConverter implements MessagePropertiesConverter {

	private static final Log LOGGER = LogFactory.getLog(DefaultMessagePropertiesConverter.class);

	private static final int DEFAULT_LONG_STRING_LIMIT = 1024;

	/**
	 * The maximum nesting depth of field tables/arrays in header values,
	 * aligned with the RabbitMQ Java client.
	 */
	private static final int MAX_NESTING_DEPTH = 32;

	private final int longStringLimit;

	private final boolean convertLongLongStrings;

	/**
	 * Construct an instance where {@link LongString}s will be returned
	 * unconverted when longer than 1024 bytes.
	 */
	public DefaultMessagePropertiesConverter() {
		this(DEFAULT_LONG_STRING_LIMIT, false);
	}

	/**
	 * Construct an instance where {@link LongString}s will be returned
	 * unconverted when longer than this limit.
	 * @param longStringLimit the limit.
	 * @since 1.4.4
	 */
	public DefaultMessagePropertiesConverter(int longStringLimit) {
		this(longStringLimit, false);
	}

	/**
	 * Construct an instance where {@link LongString}s will be returned
	 * unconverted or as a {@link java.io.DataInputStream} when longer than this limit.
	 * Use this constructor with 'true' to restore pre-1.6 behavior.
	 * @param longStringLimit the limit.
	 * @param convertLongLongStrings {@link LongString} when false,
	 * {@link java.io.DataInputStream} when true.
	 * @since 1.6
	 */
	public DefaultMessagePropertiesConverter(int longStringLimit, boolean convertLongLongStrings) {
		this.longStringLimit = longStringLimit;
		this.convertLongLongStrings = convertLongLongStrings;
	}

	@Override
	@SuppressWarnings("NullAway") // Dataflow analysis limitation
	public MessageProperties toMessageProperties(BasicProperties source, @Nullable Envelope envelope, String charset) {
		MessageProperties target = new MessageProperties();
		Map<String, Object> headers = source.getHeaders();
		if (!CollectionUtils.isEmpty(headers)) {
			for (Map.Entry<String, Object> entry : headers.entrySet()) {
				String key = entry.getKey();
				try {
					Object value = entry.getValue();
					if (MessageProperties.X_DELAY.equals(key)) {
						if (value instanceof Number numberValue) {
							long receivedDelayLongValue = Math.abs(numberValue.longValue());
							target.setReceivedDelayLong(receivedDelayLongValue);
							target.setHeader(key, receivedDelayLongValue);
						}
					}
					else if (MessageProperties.RETRY_COUNT.equals(key)) {
						if (value instanceof Number numberValue) {
							target.setRetryCount(numberValue.longValue());
						}
					}
					else if (MessageProperties.X_DEATH.equals(key)) {
						Object xDeathValue = convertLongStringIfNecessary(value, charset);
						if (xDeathValue instanceof List<?> xDeath
								&& !CollectionUtils.isEmpty(xDeath)
								&& xDeath.get(0) instanceof Map<?, ?>) {

							target.setHeader(MessageProperties.X_DEATH, xDeathValue);
						}
						else {
							LOGGER.warn("Ignoring 'x-death' header due to inappropriate format: " + xDeathValue);
						}
					}
					else {
						target.setHeader(key, convertLongStringIfNecessary(value, charset));
					}
				}
				catch (IllegalStateException ex) {
					LOGGER.warn("Ignoring '" + key + "' header: " + ex.getMessage());
				}
			}
		}
		target.setTimestamp(source.getTimestamp());
		target.setMessageId(source.getMessageId());
		target.setReceivedUserId(source.getUserId());
		target.setAppId(source.getAppId());
		target.setClusterId(source.getClusterId());
		target.setType(source.getType());
		Integer deliveryMode = source.getDeliveryMode();
		if (deliveryMode != null) {
			if (deliveryMode == 1 || deliveryMode == 2) {
				target.setReceivedDeliveryMode(MessageDeliveryMode.fromInt(deliveryMode));
			}
			else {
				LOGGER.warn("Ignoring unknown 'deliveryMode' property: " + deliveryMode);
			}
		}
		target.setDeliveryMode(null);
		target.setExpiration(source.getExpiration());
		Integer priority = source.getPriority();
		if (priority != null) {
			target.setPriority(priority);
		}
		String contentType = source.getContentType();
		if (contentType != null) {
			target.setContentType(contentType);
		}
		target.setContentEncoding(source.getContentEncoding());
		String correlationId = source.getCorrelationId();
		if (StringUtils.hasText(correlationId)) {
			target.setCorrelationId(source.getCorrelationId());
		}
		String replyTo = source.getReplyTo();
		if (replyTo != null) {
			target.setReplyTo(replyTo);
		}
		if (envelope != null) {
			target.setReceivedExchange(envelope.getExchange());
			target.setReceivedRoutingKey(envelope.getRoutingKey());
			target.setRedelivered(envelope.isRedeliver());
			target.setDeliveryTag(envelope.getDeliveryTag());
		}

		if (target.getRetryCount() == 0) {
			List<Map<String, ?>> xDeathHeader = target.getXDeathHeader();
			if (!CollectionUtils.isEmpty(xDeathHeader)) {
				Object value = xDeathHeader.get(0).get("count");

				if (value instanceof Number numberValue) {
					target.setRetryCount(numberValue.longValue());
				}
			}
		}

		return target;
	}

	@Override
	public BasicProperties fromMessageProperties(final MessageProperties source, final String charset) {
		BasicProperties.Builder target = new BasicProperties.Builder();
		Map<String, @Nullable Object> headers = convertHeadersIfNecessary(source);
		target.headers(headers)
				.timestamp(source.getTimestamp())
				.messageId(source.getMessageId())
				.userId(source.getUserId())
				.appId(source.getAppId())
				.clusterId(source.getClusterId())
				.type(source.getType());
		MessageDeliveryMode deliveryMode = source.getDeliveryMode();
		if (deliveryMode != null) {
			target.deliveryMode(MessageDeliveryMode.toInt(deliveryMode));
		}
		target.expiration(source.getExpiration())
				.priority(source.getPriority())
				.contentType(source.getContentType())
				.contentEncoding(source.getContentEncoding());
		String correlationId = source.getCorrelationId();
		if (StringUtils.hasText(correlationId)) {
			target.correlationId(correlationId);
		}
		String replyTo = source.getReplyTo();
		if (replyTo != null) {
			target.replyTo(replyTo);
		}
		return target.build();
	}

	private Map<String, @Nullable Object> convertHeadersIfNecessary(MessageProperties source) {
		Map<String, @Nullable Object> headers = source.getHeaders();
		long retryCount = source.getRetryCount();

		if (headers.isEmpty() && retryCount == 0) {
			return Collections.<String, @Nullable Object>emptyMap();
		}
		Map<String, @Nullable Object> writableHeaders = new HashMap<>();
		for (Map.Entry<String, Object> entry : headers.entrySet()) {
			writableHeaders.put(entry.getKey(), convertHeaderValueIfNecessary(entry.getValue()));
		}
		if (retryCount > 0) {
			writableHeaders.put(MessageProperties.RETRY_COUNT, retryCount);
		}
		return writableHeaders;
	}

	/**
	 * Convert a header value to a String if the value type is unsupported by AMQP, also handling values
	 * nested inside Lists or Maps.
	 * <p> {@code null} values are passed through, although Rabbit client will throw an IllegalArgumentException.
	 * @param valueArg the value.
	 * @return the converted value.
	 */
	private @Nullable Object convertHeaderValueIfNecessary(@Nullable Object valueArg) {
		Object value = valueArg;
		boolean valid = (value instanceof String) || (value instanceof byte[]) // NOSONAR boolean complexity
				|| (value instanceof Boolean) || (value instanceof Class)
				|| (value instanceof LongString) || (value instanceof Integer) || (value instanceof Long)
				|| (value instanceof Float) || (value instanceof Double) || (value instanceof BigDecimal)
				|| (value instanceof Short) || (value instanceof Byte) || (value instanceof Date)
				|| (value instanceof List) || (value instanceof Map) || (value instanceof Object[]);
		if (!valid && value != null) {
			value = value.toString();
		}
		else if (value instanceof Object[] array) {
			@Nullable Object[] writableArray = new Object[array.length];
			for (int i = 0; i < writableArray.length; i++) {
				writableArray[i] = convertHeaderValueIfNecessary(array[i]);
			}
			value = writableArray;
		}
		else if (value instanceof List<?> values) {
			List<@Nullable Object> writableList = new ArrayList<>(values.size());
			for (Object listValue : values) {
				writableList.add(convertHeaderValueIfNecessary(listValue));
			}
			value = writableList;
		}
		else if (value instanceof Map<?, ?>) {
			@SuppressWarnings("unchecked")
			Map<String, @Nullable Object> originalMap = (Map<String, @Nullable Object>) value;
			Map<String, @Nullable Object> writableMap = new HashMap<>(originalMap.size());
			for (Map.Entry<String, Object> entry : originalMap.entrySet()) {
				writableMap.put(entry.getKey(), convertHeaderValueIfNecessary(entry.getValue()));
			}
			value = writableMap;
		}
		else if (value instanceof Class<?> clazz) {
			value = clazz.getName();
		}
		return value;
	}

	/**
	 * Convert a LongString value to either a String or DataInputStream based on a
	 * length-driven threshold. If the length is {@link #longStringLimit} bytes or less, a
	 * String will be returned, otherwise a DataInputStream is returned or the {@link LongString}
	 * is returned unconverted if {@link #convertLongLongStrings} is true.
	 * @param longString the long string.
	 * @param charset the charset.
	 * @return the converted string.
	 */
	private Object convertLongString(LongString longString, String charset) {
		try {
			if (longString.length() <= this.longStringLimit) {
				return new String(longString.getBytes(), charset);
			}
			else {
				return this.convertLongLongStrings ? longString.getStream() : longString;
			}
		}
		catch (Exception e) {
			throw RabbitExceptionTranslator.convertRabbitAccessException(e);
		}
	}

	/**
	 * Converts a LongString value using {@link #convertLongString(LongString, String)}, also handling values
	 * nested in Lists or Maps.
	 * @param valueArg the value.
	 * @param charset the charset.
	 * @return the converted string.
	 * @throws IllegalStateException if Lists or Maps are nested deeper than {@value #MAX_NESTING_DEPTH}.
	 */
	private Object convertLongStringIfNecessary(Object valueArg, String charset) {
		return convertLongStringIfNecessary(valueArg, charset, 0);
	}

	private Object convertLongStringIfNecessary(Object valueArg, String charset, int depth) {
		if (valueArg instanceof LongString longStr) {
			return convertLongString(longStr, charset);
		}

		if (valueArg instanceof List<?> || valueArg instanceof Map<?, ?>) {
			Assert.state(depth < MAX_NESTING_DEPTH,
					() -> "the value nesting depth exceeds the maximum of " + MAX_NESTING_DEPTH);
		}

		if (valueArg instanceof List<?> values) {
			List<Object> convertedList = new ArrayList<>(values.size());
			values.forEach(value -> convertedList.add(this.convertLongStringIfNecessary(value, charset, depth + 1)));
			return convertedList;
		}

		if (valueArg instanceof Map<?, ?> originalMap) {
			Map<String, Object> convertedMap = new HashMap<>();
			originalMap.forEach((key, value) ->
					convertedMap.put((String) key, this.convertLongStringIfNecessary(value, charset, depth + 1)));
			return convertedMap;
		}

		return valueArg;
	}

}
