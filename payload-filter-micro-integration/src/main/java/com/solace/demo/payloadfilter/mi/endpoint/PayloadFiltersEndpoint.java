package com.solace.demo.payloadfilter.mi.endpoint;

import com.solace.demo.payloadfilter.core.PayloadFilters;
import com.solace.demo.payloadfilter.mi.interceptor.FlowRuntime;
import com.solace.demo.payloadfilter.mi.interceptor.PayloadFilterRegistry;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;

/**
 * {@code GET /actuator/payloadfilters}: every business flow with its topology, its effective
 * SpEL filter (the compiled form for SNS policies), and live counters.
 * {@code GET /actuator/payloadfilters/{flowId}} returns a single flow.
 *
 * <p>The test harness reads this endpoint to put the micro-integration's own counters in its report.
 */
@Endpoint(id = "payloadfilters")
public class PayloadFiltersEndpoint {

  private final PayloadFilterRegistry registry;

  public PayloadFiltersEndpoint(PayloadFilterRegistry registry) {
    this.registry = registry;
  }

  @ReadOperation
  public Map<String, Object> flows() {
    List<Map<String, Object>> flows = new ArrayList<>();
    long matched = 0;
    long filtered = 0;
    long errors = 0;
    for (FlowRuntime rt : registry.flows()) {
      flows.add(describe(rt));
      matched += rt.matched();
      filtered += rt.filteredOut();
      errors += rt.errors();
    }
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("flowCount", flows.size());
    body.put("totals", Map.of("evaluated", matched + filtered + errors, "matched", matched,
        "filteredOut", filtered, "errors", errors));
    body.put("flows", flows);
    return body;
  }

  @ReadOperation
  public Map<String, Object> flow(@Selector String flowId) {
    return registry.flows().stream()
        .filter(rt -> rt.id().equals(flowId))
        .findFirst()
        .map(PayloadFiltersEndpoint::describe)
        .orElse(null);
  }

  private static Map<String, Object> describe(FlowRuntime rt) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("id", rt.id());
    m.put("owner", rt.flow().getOwner());
    m.put("description", rt.flow().getDescription());
    m.put("workflow", rt.index());
    m.put("sourceTopics", rt.flow().getSourceTopics());
    m.put("inputQueue", rt.inputQueue());
    m.put("inputBinding", rt.inputBinding());
    m.put("outputTopic", rt.flow().getOutputTopic());
    m.put("outputBinding", rt.outputBinding());
    m.put("consumerQueues", rt.flow().getConsumerQueues());
    m.put("filterType", PayloadFilters.filterType(rt.flow()));
    if (rt.flow().getFilter().hasSnsPolicy()) {
      m.put("snsPolicy", rt.flow().getFilter().getSnsPolicy());
    }
    m.put("spel", rt.filter().getExpressionString());
    m.put("onError", rt.onError());
    Map<String, Object> stats = new LinkedHashMap<>();
    stats.put("evaluated", rt.evaluated());
    stats.put("matched", rt.matched());
    stats.put("filteredOut", rt.filteredOut());
    stats.put("errors", rt.errors());
    stats.put("meanEvaluationMicros", Math.round(rt.meanEvaluationMicros() * 100) / 100.0);
    m.put("stats", stats);
    return m;
  }
}
