package com.solace.demo.payloadfilter.core;

import com.solace.demo.payloadfilter.core.config.FilterDefinition;
import com.solace.demo.payloadfilter.core.config.FlowDefinition;
import com.solace.demo.payloadfilter.core.sns.SnsFilterPolicyCompiler;
import com.solace.demo.payloadfilter.core.spel.SpelPayloadFilter;

/**
 * Entry point that turns a flow's {@link FilterDefinition} (SpEL or SNS policy) into a compiled
 * {@link SpelPayloadFilter}.
 */
public final class PayloadFilters {

  private PayloadFilters() {}

  /** Compiles the filter of {@code flow}, translating an SNS policy to SpEL first if needed. */
  public static SpelPayloadFilter compile(FlowDefinition flow) {
    FilterDefinition def = flow.getFilter();
    String spel;
    if (def.hasSnsPolicy()) {
      try {
        spel = SnsFilterPolicyCompiler.compile(def.getSnsPolicy());
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("flow '" + flow.getId() + "': invalid sns-policy: " + e.getMessage(), e);
      }
    } else {
      spel = def.getSpel();
    }
    return SpelPayloadFilter.compile(flow.getId(), spel);
  }

  /** "spel" or "sns-policy" (for logs / actuator). */
  public static String filterType(FlowDefinition flow) {
    return flow.getFilter().hasSnsPolicy() ? "sns-policy" : "spel";
  }
}
