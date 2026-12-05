package com.solace.demo.payloadfilter.mi.config;

/**
 * Naming convention that links a business flow to its MDK workflow and Spring Cloud Stream
 * bindings.
 *
 * <p>The flow at position {@code i} in {@code payload-filter.flows} becomes:
 *
 * <pre>
 *   solace.connector.workflows.{i}            MDK workflow (named after the flow id)
 *   spring.cloud.stream.bindings.input-{i}    Solace consumer binding  (flow input queue)
 *   spring.cloud.stream.bindings.output-{i}   Solace producer binding  (flow output topic)
 * </pre>
 *
 * The {@code input-N / output-N} names follow the MDK sample convention. The index is the
 * position in the full list, including disabled flows, so disabling one flow does not renumber
 * the others.
 */
public final class FlowBindingNames {

  private FlowBindingNames() {}

  public static String workflowId(int index) {
    return Integer.toString(index);
  }

  public static String input(int index) {
    return "input-" + index;
  }

  public static String output(int index) {
    return "output-" + index;
  }
}
