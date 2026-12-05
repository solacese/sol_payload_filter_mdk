package com.solace.demo.payloadfilter.mi.interceptor;

import com.solace.connector.core.customizer.ProducerBindingMessageInterceptor;
import com.solace.connector.core.customizer.ProducerBindingMessageInterceptorFactory;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.stream.binder.ProducerProperties;
import org.springframework.core.Ordered;

/**
 * MDK extension point: the framework calls {@link #createIfNecessary} once for every producer
 * (output) binding of every workflow. We return a {@link PayloadFilterProducerInterceptor} for the
 * output bindings that belong to a business flow, and {@code null} for anything else (for example
 * DMQ bindings).
 *
 * <p>The highest precedence ensures that the filter runs before any other producer interceptor, so
 * no work is done on messages that will be dropped.
 */
public final class PayloadFilterProducerInterceptorFactory implements ProducerBindingMessageInterceptorFactory {

  private static final Logger LOG = LoggerFactory.getLogger(PayloadFilterProducerInterceptorFactory.class);

  private final PayloadFilterRegistry registry;

  public PayloadFilterProducerInterceptorFactory(PayloadFilterRegistry registry) {
    this.registry = registry;
  }

  @Override
  public @Nullable ProducerBindingMessageInterceptor createIfNecessary(String binderType, ProducerProperties properties) {
    FlowRuntime flow = registry.forOutputBinding(properties.getBindingName());
    if (flow == null) {
      return null;
    }
    if (!"solace".equals(binderType)) {
      throw new IllegalStateException("payload-filter flows must publish through the Solace binder, but binding "
          + properties.getBindingName() + " uses '" + binderType + "'");
    }
    LOG.info("Attaching payload filter of flow '{}' to output binding {}", flow.id(), properties.getBindingName());
    return new PayloadFilterProducerInterceptor(flow);
  }

  @Override
  public int getOrder() {
    return Ordered.HIGHEST_PRECEDENCE;
  }
}
