package com.solace.demo.payloadfilter.core.spel;

import java.util.Map;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.PropertyAccessor;
import org.springframework.expression.TypedValue;

/**
 * Read-only SpEL {@link PropertyAccessor} that lets filters navigate JSON objects with property
 * syntax ({@code payload.data.category}) and returns {@code null} for keys that are not present,
 * instead of throwing.
 *
 * <p>Together with SpEL's null-safe navigator {@code ?.}, expressions read naturally:
 *
 * <pre>{@code payload.data?.new_status?.status == 'PURGE'}</pre>
 *
 * <p>Writes are never allowed: filters cannot modify the message.
 */
final class LenientMapAccessor implements PropertyAccessor {

  @Override
  public Class<?>[] getSpecificTargetClasses() {
    return new Class<?>[] {Map.class};
  }

  @Override
  public boolean canRead(EvaluationContext context, Object target, String name) {
    return target instanceof Map;
  }

  @Override
  public TypedValue read(EvaluationContext context, Object target, String name) {
    Object value = ((Map<?, ?>) target).get(name);
    return value == null ? TypedValue.NULL : new TypedValue(value);
  }

  @Override
  public boolean canWrite(EvaluationContext context, Object target, String name) {
    return false;
  }

  @Override
  public void write(EvaluationContext context, Object target, String name, Object newValue) {
    throw new UnsupportedOperationException("payload filters are read-only");
  }
}
