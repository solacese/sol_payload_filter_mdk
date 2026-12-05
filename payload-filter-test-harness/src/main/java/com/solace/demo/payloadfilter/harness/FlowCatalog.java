package com.solace.demo.payloadfilter.harness;

import com.solace.demo.payloadfilter.core.PayloadFilters;
import com.solace.demo.payloadfilter.core.config.FlowDefinition;
import com.solace.demo.payloadfilter.core.config.PayloadFilterConfig;
import com.solace.demo.payloadfilter.core.spel.SpelPayloadFilter;
import com.solace.demo.payloadfilter.core.topic.SolaceTopicMatcher;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The harness's view of the business flows, loaded from the same
 * {@code config/payload-filter-flows.yml} the micro-integration uses. It works as an
 * <b>oracle</b>: for any published event it computes which flows must accept it, and therefore
 * which consumer queues must receive it.
 *
 * <p>The oracle uses the same filter engine as the MI ({@code payload-filter-core}). What the
 * load test verifies independently is everything around the filter, end to end: topic-to-queue
 * fan-out on the broker, the MDK workflow, the drop/ACK mechanics, republishing, and delivery
 * to consumer queues, with no message missing, unexpected or duplicated. The filter semantics
 * themselves are verified against the AWS-documented examples by {@code SnsSemanticsTest} in
 * the core module.
 */
public final class FlowCatalog {

  /** A compiled flow. */
  public record Flow(FlowDefinition def, SpelPayloadFilter filter) {
    public String id() {
      return def.getId();
    }

    /** True if the broker copies an event published on {@code topic} to this flow's input queue. */
    public boolean subscribesTo(String topic) {
      for (String sub : def.getSourceTopics()) {
        if (SolaceTopicMatcher.matches(sub, topic)) {
          return true;
        }
      }
      return false;
    }
  }

  private final PayloadFilterConfig config;
  private final List<Flow> flows = new ArrayList<>();
  /** consumer queue → output topics it subscribes to. */
  private final Map<String, Set<String>> queueSubscriptions = new LinkedHashMap<>();
  /** consumer queue → flows that feed it. */
  private final Map<String, List<Flow>> queueFlows = new LinkedHashMap<>();

  public FlowCatalog(PayloadFilterConfig config) {
    this.config = config;
    config.validate();
    for (FlowDefinition def : config.enabledFlows()) {
      flows.add(new Flow(def, PayloadFilters.compile(def)));
    }
    for (Flow f : flows) {
      for (String q : f.def().getConsumerQueues()) {
        queueSubscriptions.computeIfAbsent(q, k -> new LinkedHashSet<>()).add(f.def().getOutputTopic());
      }
    }
    // A queue receives everything published to any topic it subscribes to (normally one flow's output).
    for (String q : queueSubscriptions.keySet()) {
      List<Flow> feeding = new ArrayList<>();
      for (Flow f : flows) {
        if (queueSubscriptions.get(q).contains(f.def().getOutputTopic())) {
          feeding.add(f);
        }
      }
      queueFlows.put(q, feeding);
    }
  }

  public PayloadFilterConfig config() {
    return config;
  }

  public List<Flow> flows() {
    return flows;
  }

  public Set<String> consumerQueues() {
    return queueSubscriptions.keySet();
  }

  public Set<String> subscriptionsOf(String queue) {
    return queueSubscriptions.get(queue);
  }

  public List<Flow> flowsFeeding(String queue) {
    return queueFlows.get(queue);
  }

  /** Ids of flows that subscribe to {@code topic} AND whose filter accepts {@code body}. */
  public List<Flow> acceptingFlows(String topic, Map<String, Object> body) {
    List<Flow> out = new ArrayList<>(2);
    for (Flow f : flows) {
      if (f.subscribesTo(topic) && body != null && f.filter().matches(body, Map.of())) {
        out.add(f);
      }
    }
    return out;
  }

  /** Flows whose input queue receives a copy of every event published on {@code topic} (pre-filter). */
  public List<Flow> subscribedFlows(String topic) {
    return flows.stream().filter(f -> f.subscribesTo(topic)).toList();
  }
}
