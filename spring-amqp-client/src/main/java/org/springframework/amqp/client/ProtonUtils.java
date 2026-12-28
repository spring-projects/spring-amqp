/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.amqp.client;

import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import javax.net.ssl.SSLException;

import org.apache.qpid.protonj2.client.AdvancedMessage;
import org.apache.qpid.protonj2.client.ErrorCondition;
import org.apache.qpid.protonj2.client.Message;
import org.apache.qpid.protonj2.client.exceptions.ClientConnectionRemotelyClosedException;
import org.apache.qpid.protonj2.client.exceptions.ClientConnectionSecurityException;
import org.apache.qpid.protonj2.client.exceptions.ClientException;
import org.apache.qpid.protonj2.client.exceptions.ClientLinkRemotelyClosedException;
import org.apache.qpid.protonj2.client.exceptions.ClientResourceRemotelyClosedException;
import org.apache.qpid.protonj2.client.exceptions.ClientSessionRemotelyClosedException;
import org.apache.qpid.protonj2.types.messaging.Header;
import org.jspecify.annotations.Nullable;

import org.springframework.amqp.AmqpAuthenticationException;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.AmqpResourceNotAvailableException;
import org.springframework.amqp.AmqpTimeoutException;
import org.springframework.amqp.UncategorizedAmqpException;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.amqp.utils.JavaUtils;
import org.springframework.util.StringUtils;

/**
 * Utility methods between ProtonJ and Spring API.
 *
 * @author Artem Bilan
 * @author WooSeung Kim
 * @author Tanishq Choudhary
 * @author Yingzi Zhang
 *
 * @since 4.1
 */
public final class ProtonUtils {

	private static final String ERROR_UNAUTHORIZED_ACCESS = "amqp:unauthorized-access";

	private static final String ERROR_NOT_FOUND = "amqp:not-found";

	private static final String ERROR_RESOURCE_DELETED = "amqp:resource-deleted";

	private static final String PROTON_TYPES_PACKAGE = "org.apache.qpid.protonj2.types";

	/**
	 * Convert a Spring AMQP message to a ProtonJ message.
	 * The {@link MessageProperties#DELIVERY_TIME} header is set as a message annotation.
	 * @param message the Spring AMQP message to convert from.
	 * @return the ProtonJ message based on the provided Spring AMQP message.
	 */
	public static Message<?> toProtonMessage(org.springframework.amqp.core.Message message) {
		MessageProperties messageProperties = message.getMessageProperties();
		try {
			String messageId = messageProperties.getMessageId();

			Message<byte[]> protonMessage =
					Message.create(message.getBody())
							.messageId(messageId)
							.contentType(messageProperties.getContentType())
							.priority(messageProperties.getPriority().byteValue())
							.correlationId(messageProperties.getCorrelationId())
							.replyTo(messageProperties.getReplyTo())
							.durable(MessageDeliveryMode.PERSISTENT.equals(messageProperties.getDeliveryMode()));

			// TODO until fix in ProtonJ - returns Message<?> instead of Message<T>
			protonMessage.contentEncoding(messageProperties.getContentEncoding());

			String userId = messageProperties.getUserId();
			if (userId != null) {
				protonMessage.userId(userId.getBytes());
			}

			Date timestamp = messageProperties.getTimestamp();
			if (timestamp == null) {
				timestamp = new Date();
			}
			protonMessage.creationTime(timestamp.getTime());

			String expiration = messageProperties.getExpiration();
			if (StringUtils.hasText(expiration)) {
				protonMessage.timeToLive(Long.parseLong(expiration));
			}

			Map<String, @Nullable Object> headers = messageProperties.getHeaders();
			for (Map.Entry<String, @Nullable Object> entry : headers.entrySet()) {
				if (MessageProperties.DELIVERY_TIME.equals(entry.getKey())) {
					protonMessage.annotation(entry.getKey(), entry.getValue());
				}
				else {
					protonMessage.property(entry.getKey(), convertHeaderValueIfNecessary(entry.getValue()));
				}
			}

			return protonMessage;
		}
		catch (ClientException ex) {
			throw toAmqpException(ex);
		}
	}

	/**
	 * Convert a header value to a String if the value type is not supported by the ProtonJ encoder.
	 * @param value the value.
	 * @return the converted value.
	 */
	private static @Nullable Object convertHeaderValueIfNecessary(@Nullable Object value) {
		if (value == null || (value instanceof String) || (value instanceof byte[]) // NOSONAR boolean complexity
				|| (value instanceof Boolean) || (value instanceof Character)
				|| (value instanceof Byte) || (value instanceof Short) || (value instanceof Integer)
				|| (value instanceof Long) || (value instanceof Float) || (value instanceof Double)
				|| (value instanceof UUID) || (value instanceof Date)
				|| (value instanceof List) || (value instanceof Map)
				|| value.getClass().getPackageName().startsWith(PROTON_TYPES_PACKAGE)) {

			return value;
		}
		else if (value instanceof Class<?> clazz) {
			return clazz.getName();
		}
		else {
			return value.toString();
		}
	}

	/**
	 * Convert a ProtonJ message to the Spring AMQP message.
	 * Only messages with binary body are supported.
	 * A delivery time annotation takes precedence over the corresponding
	 * application property.
	 * @param message the ProtonJ message to convert from.
	 * @return the Spring AMQP message based on the provided ProtonJ message.
	 */
	public static org.springframework.amqp.core.Message fromProtonMessage(Message<?> message) {
		try {
			Object body = message.body();
			if (!(body instanceof byte[])) {
				throw new MessageConversionException("Only binary data is supported for converting from ProtonJ message");
			}
			MessageBuilder messageBuilder = MessageBuilder.withBody((byte[]) body);

			JavaUtils.INSTANCE
					.acceptIfNotNull(message.messageId(),
							(messageId) -> messageBuilder.setMessageId(messageId.toString()))
					.acceptIfNotNull(message.contentType(), messageBuilder::setContentType)
					.acceptIfNotNull(message.correlationId(),
							(correlationId) -> messageBuilder.setCorrelationId(correlationId.toString()))
					.acceptIfNotNull(message.userId(), (userId) -> messageBuilder.setUserId(new String(userId)))
					.acceptIfNotNull(message.replyTo(), messageBuilder::setReplyTo);

			long creationTime = message.creationTime();
			if (creationTime > 0) {
				messageBuilder.setTimestamp(new Date(creationTime));
			}

			long timeToLive = message.timeToLive();
			if (hasTimeToLive(message, timeToLive)) {
				messageBuilder.setExpiration(Long.toString(timeToLive));
			}

			message.forEachProperty(messageBuilder::setHeader);
			Object deliveryTime = message.annotation(MessageProperties.DELIVERY_TIME);
			if (deliveryTime instanceof Long epochMillis) {
				messageBuilder.setHeader(MessageProperties.DELIVERY_TIME, epochMillis);
			}
			else if (deliveryTime instanceof Date timestamp) {
				messageBuilder.setHeader(MessageProperties.DELIVERY_TIME, timestamp.getTime());
			}

			return messageBuilder
					.setContentEncoding(message.contentEncoding())
					.setPriority(Byte.valueOf(message.priority()).intValue())
					.setDeliveryMode(message.durable()
							? MessageDeliveryMode.PERSISTENT
							: MessageDeliveryMode.NON_PERSISTENT)
					.setReceivedRoutingKey(message.to())
					.build();
		}
		catch (ClientException ex) {
			throw toAmqpException(ex);
		}
	}

	private static boolean hasTimeToLive(Message<?> message, long timeToLive) throws ClientException {
		if (message instanceof AdvancedMessage<?> advancedMessage) {
			Header header = advancedMessage.header();
			return header != null && header.hasTimeToLive();
		}
		return timeToLive > 0;
	}

	/**
	 * Convert a {@link Future} to a {@link Supplier}.
	 * @param future the future to covert from.
	 * @param timeout for how long to wait for the {@link Future} result.
	 * @param <T> the value type.
	 * @return a {@link Supplier} calling the provided {@link Future}.
	 */
	public static <T> Supplier<T> toSupplier(Future<T> future, long timeout) {
		return () -> {
			try {
				if (timeout > 0) {
					return future.get(timeout, TimeUnit.MILLISECONDS);
				}
				else {
					return future.get();
				}
			}
			catch (InterruptedException ex) {
				Thread.currentThread().interrupt();
				throw new UncategorizedAmqpException(ex);
			}
			catch (TimeoutException ex) {
				throw toAmqpException(ex);
			}
			catch (ExecutionException ex) {
				throw toAmqpException(ex);
			}
		};
	}

	/**
	 * Wrap an exception to an {@link AmqpException} implementation.
	 * @param ex the exception from Proton client to wrap.
	 * @return the {@link AmqpException} implementation.
	 */
	public static AmqpException toAmqpException(Exception ex) {
		if (ex instanceof AmqpException amqpException) {
			return amqpException;
		}
		else if (ex instanceof ClientException clientException) {
			return toAmqpException(clientException);
		}
		else if (ex instanceof TimeoutException) {
			return new AmqpTimeoutException(ex);
		}
		else {
			return new AmqpException(ex);
		}
	}

	/**
	 * Wrap an {@link ExecutionException} to an {@link AmqpException} implementation.
	 * @param ex the exception from Proton client to wrap.
	 * @return the {@link AmqpException} implementation.
	 */
	public static AmqpException toAmqpException(ExecutionException ex) {
		Throwable cause = ex.getCause();
		if (cause instanceof ClientException clientException) {
			return toAmqpException(clientException);
		}
		else {
			return new AmqpException(cause == null ? ex : cause);
		}
	}

	/**
	 * Wrap an {@link ClientException} to an {@link AmqpException} implementation.
	 * @param ex the exception from Proton client to wrap.
	 * @return the {@link AmqpException} implementation.
	 */
	public static AmqpException toAmqpException(ClientException ex) {
		return toAmqpException(ex, null);
	}

	static AmqpException toAmqpException(ClientException ex, @Nullable String format, Object... args) {
		return toAmqpException(ex, true, format, args);
	}

	private static AmqpException toAmqpException(ClientException ex, boolean checkCause, @Nullable String format,
			Object... args) {

		String message = format != null ? String.format(format, args) : null;
		AmqpException result;
		if (ex.getCause() instanceof SSLException sslException) {
			result = new AmqpAuthenticationException(sslException);
		}
		else if (ex instanceof ClientConnectionSecurityException) {
			result = new AmqpAuthenticationException(ex);
		}
		else {
			String exMessage = ex.getMessage();
			if (isNetworkError(ex)) {
				result = new AmqpConnectException(exMessage != null ? exMessage : "Connection error", ex);
			}
			else if (ex instanceof ClientSessionRemotelyClosedException
					|| ex instanceof ClientLinkRemotelyClosedException) {

				ErrorCondition errorCondition =
						((ClientResourceRemotelyClosedException) ex).getErrorCondition();

				if (isUnauthorizedAccess(errorCondition)) {
					result = new AmqpAuthenticationException(ex);
				}
				else {
					result = new AmqpResourceNotAvailableException(
							exMessage != null ? exMessage : "Resource is not available", ex);
				}
			}
			else if (ex instanceof ClientConnectionRemotelyClosedException clientConnectionRemotelyClosedException) {
				ErrorCondition errorCondition = clientConnectionRemotelyClosedException.getErrorCondition();
				if (isNetworkError(ex) || !isUnauthorizedAccess(errorCondition)) {
					result = new AmqpConnectException(exMessage != null ? exMessage : "Connection error", ex);
				}
				else {
					result = new AmqpException(exMessage != null ? exMessage : "Connection error", ex);
				}
			}
			else {
				result = message != null ? new AmqpClientException(message, ex) : new AmqpException(ex);
			}
		}
		if (checkCause
				&& AmqpException.class.getName().equals(result.getClass().getName())
				&& ex.getCause() instanceof ClientException clientException) {
			// we end up with a generic exception, we try to narrow down with the cause
			result = toAmqpException(clientException, false, format, args);
		}
		return result;
	}

	static boolean resourceDeleted(ClientResourceRemotelyClosedException ex) {
		return isResourceDeleted(ex.getErrorCondition());
	}

	static boolean notFound(ClientResourceRemotelyClosedException ex) {
		return isNotFound(ex.getErrorCondition());
	}

	static boolean unauthorizedAccess(ClientResourceRemotelyClosedException ex) {
		return isUnauthorizedAccess(ex.getErrorCondition());
	}

	private static boolean isUnauthorizedAccess(@Nullable ErrorCondition errorCondition) {
		return errorConditionEquals(errorCondition, ERROR_UNAUTHORIZED_ACCESS);
	}

	private static boolean isNotFound(@Nullable ErrorCondition errorCondition) {
		return errorConditionEquals(errorCondition, ERROR_NOT_FOUND);
	}

	private static boolean isResourceDeleted(@Nullable ErrorCondition errorCondition) {
		return errorConditionEquals(errorCondition, ERROR_RESOURCE_DELETED);
	}

	private static boolean errorConditionEquals(@Nullable ErrorCondition errorCondition, String expected) {
		return errorCondition != null && expected.equals(errorCondition.condition());
	}

	private static boolean isNetworkError(ClientException e) {
		if (e instanceof ClientConnectionRemotelyClosedException) {
			String message = e.getMessage();
			if (message != null) {
				message = message.toLowerCase();
				return message.contains("connection reset") || message.contains("connection refused");
			}
		}
		return false;
	}

	private ProtonUtils() {
	}

}
