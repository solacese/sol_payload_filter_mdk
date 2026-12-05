package com.solace.demo.payloadfilter.core.json;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import tools.jackson.databind.json.JsonMapper;

/**
 * Turns a message payload, in whatever Java type the Solace binder or MDK framework delivers it,
 * into a JSON object tree ({@code Map<String, Object>} / {@code List<Object>} / scalars) that the
 * SpEL filter can navigate.
 *
 * <p>Supported payload types:
 *
 * <ul>
 *   <li>{@code byte[]} / {@link ByteBuffer}: Solace {@code BytesMessage} (UTF-8 JSON)
 *   <li>{@link String} / {@link CharSequence}: Solace {@code TextMessage}
 *   <li>{@link Map}: already-parsed payloads, e.g. when an MDK transform has deserialized JSON
 * </ul>
 *
 * <p>A payload that is not a JSON <em>object</em> (an array, a scalar, invalid JSON) raises
 * {@link NotJsonObjectException}. Like SNS, the flow then handles it through its
 * {@code on-error} action (DROP by default, i.e. "does not match").
 */
public final class JsonPayloads {

  /** One shared, thread-safe mapper. Jackson 3 mappers are immutable once built. */
  private static final JsonMapper MAPPER = JsonMapper.builder().build();

  private JsonPayloads() {}

  /** The shared mapper (used by the SNS policy compiler and by the test harness). */
  public static JsonMapper mapper() {
    return MAPPER;
  }

  /**
   * Parses the payload into a JSON object.
   *
   * @throws NotJsonObjectException if the payload is not a JSON object
   */
  @SuppressWarnings("unchecked")
  public static Map<String, Object> toJsonObject(Object payload) {
    if (payload == null) {
      throw new NotJsonObjectException("payload is null");
    }
    if (payload instanceof Map<?, ?> map) {
      return (Map<String, Object>) map;
    }
    Object tree;
    try {
      if (payload instanceof byte[] bytes) {
        tree = MAPPER.readValue(bytes, Object.class);
      } else if (payload instanceof ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        byte[] bytes = new byte[dup.remaining()];
        dup.get(bytes);
        tree = MAPPER.readValue(bytes, Object.class);
      } else if (payload instanceof CharSequence text) {
        tree = MAPPER.readValue(text.toString(), Object.class);
      } else {
        throw new NotJsonObjectException("unsupported payload type " + payload.getClass().getName());
      }
    } catch (NotJsonObjectException e) {
      throw e;
    } catch (RuntimeException e) { // Jackson 3 exceptions are unchecked
      throw new NotJsonObjectException("payload is not valid JSON: " + e.getMessage(), e);
    }
    if (tree instanceof Map<?, ?> map) {
      return (Map<String, Object>) map;
    }
    throw new NotJsonObjectException("payload is valid JSON but not a JSON object (was "
        + (tree == null ? "null" : tree.getClass().getSimpleName()) + ")");
  }

  /** Serializes a JSON tree to UTF-8 bytes. */
  public static byte[] toBytes(Object tree) {
    return MAPPER.writeValueAsBytes(tree);
  }

  /** Serializes a JSON tree to a String. */
  public static String toJson(Object tree) {
    return MAPPER.writeValueAsString(tree);
  }

  /** Decodes UTF-8 bytes to a String (helper for logging). */
  public static String utf8(byte[] bytes) {
    return new String(bytes, StandardCharsets.UTF_8);
  }

  /** Thrown when a payload cannot be interpreted as a JSON object. */
  public static final class NotJsonObjectException extends RuntimeException {
    public NotJsonObjectException(String message) {
      super(message);
    }

    public NotJsonObjectException(String message, Throwable cause) {
      super(message, cause);
    }
  }
}
