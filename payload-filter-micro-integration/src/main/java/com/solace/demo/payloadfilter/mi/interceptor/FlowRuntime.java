package com.solace.demo.payloadfilter.mi.interceptor;

import com.solace.demo.payloadfilter.core.PayloadFilters;
import com.solace.demo.payloadfilter.core.config.FlowDefaults;
import com.solace.demo.payloadfilter.core.config.FlowDefinition;
import com.solace.demo.payloadfilter.core.config.OnErrorAction;
import com.solace.demo.payloadfilter.core.spel.SpelPayloadFilter;
import com.solace.demo.payloadfilter.mi.config.FlowBindingNames;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

/**
 * Runtime state of one business flow: its definition, compiled filter, and live counters.
 *
 * <p>The counters are {@link LongAdder}s, which handle contention cheaply. They feed the
 * {@code /actuator/payloadfilters} endpoint, the periodic statistics log line, and the Micrometer
 * meters {@code payload.filter.messages{flow,result}}.
 */
public final class FlowRuntime {

  private final int index;
  private final FlowDefinition flow;
  private final FlowDefaults defaults;
  private final SpelPayloadFilter filter;
  private final OnErrorAction onError;

  final LongAdder matched = new LongAdder();
  final LongAdder filteredOut = new LongAdder();
  final LongAdder errors = new LongAdder();
  final LongAdder evaluationNanos = new LongAdder();
  final AtomicBoolean payloadTypeLogged = new AtomicBoolean();

  FlowRuntime(int index, FlowDefinition flow, FlowDefaults defaults) {
    this.index = index;
    this.flow = flow;
    this.defaults = defaults;
    this.filter = PayloadFilters.compile(flow); // throws at start-up if the filter is invalid
    this.onError = flow.resolveOnError(defaults);
  }

  public int index() {
    return index;
  }

  public FlowDefinition flow() {
    return flow;
  }

  public String id() {
    return flow.getId();
  }

  public SpelPayloadFilter filter() {
    return filter;
  }

  public OnErrorAction onError() {
    return onError;
  }

  public boolean addFlowHeader() {
    return defaults.isAddFlowHeader();
  }

  public String inputBinding() {
    return FlowBindingNames.input(index);
  }

  public String outputBinding() {
    return FlowBindingNames.output(index);
  }

  public String inputQueue() {
    return flow.resolveInputQueue(defaults);
  }

  public long matched() {
    return matched.sum();
  }

  public long filteredOut() {
    return filteredOut.sum();
  }

  public long errors() {
    return errors.sum();
  }

  public long evaluated() {
    return matched.sum() + filteredOut.sum() + errors.sum();
  }

  /** Mean filter cost (parse + evaluate) in microseconds. */
  public double meanEvaluationMicros() {
    long n = evaluated();
    return n == 0 ? 0.0 : evaluationNanos.sum() / 1_000.0 / n;
  }
}
