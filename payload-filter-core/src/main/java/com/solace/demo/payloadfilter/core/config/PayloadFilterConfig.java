package com.solace.demo.payloadfilter.core.config;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Root of the {@code payload-filter.*} configuration tree, normally kept in
 * {@code config/payload-filter-flows.yml}. The micro-integration and the test harness both load
 * that same file.
 *
 * <pre>{@code
 * payload-filter:
 *   defaults:
 *     input-queue-prefix: "pf.in."
 *     on-error: DROP
 *   flows:
 *     - id: cashmgt-earmark-cash-out
 *       source-topics: [ "psm/payments/platform-authorizations/>" ]
 *       output-topic: "psm/filtered/psm-cashmgt/earmark-cash-out/v1"
 *       filter:
 *         sns-policy: |
 *           { "event_type": ["platform-authorization"], ... }
 *       consumer-queues: [ "psm-cashmgt.earmark" ]
 * }</pre>
 */
public class PayloadFilterConfig {

  public static final String PREFIX = "payload-filter";

  private FlowDefaults defaults = new FlowDefaults();

  private List<FlowDefinition> flows = new ArrayList<>();

  public FlowDefaults getDefaults() {
    return defaults;
  }

  public void setDefaults(FlowDefaults defaults) {
    this.defaults = defaults;
  }

  public List<FlowDefinition> getFlows() {
    return flows;
  }

  public void setFlows(List<FlowDefinition> flows) {
    this.flows = flows;
  }

  /** The enabled flows, in configuration order. */
  public List<FlowDefinition> enabledFlows() {
    return flows.stream().filter(FlowDefinition::isEnabled).toList();
  }

  /**
   * Validates the structural rules that can be checked without a broker: unique ids, required
   * fields, and exactly one filter style per flow.
   *
   * @throws IllegalStateException describing every problem found
   */
  public void validate() {
    List<String> problems = new ArrayList<>();
    Set<String> ids = new HashSet<>();
    for (int i = 0; i < flows.size(); i++) {
      FlowDefinition f = flows.get(i);
      String where = "payload-filter.flows[" + i + "]" + (f.getId() != null ? " (" + f.getId() + ")" : "");
      if (f.getId() == null || f.getId().isBlank()) {
        problems.add(where + ": 'id' is required");
      } else if (!f.getId().matches("[A-Za-z0-9._-]+")) {
        problems.add(where + ": 'id' may only contain letters, digits, '.', '_' and '-'");
      } else if (!ids.add(f.getId())) {
        problems.add(where + ": duplicate flow id");
      }
      if (!f.isEnabled()) {
        continue;
      }
      if (f.getSourceTopics() == null || f.getSourceTopics().isEmpty()) {
        problems.add(where + ": at least one 'source-topics' entry is required");
      }
      if (f.getOutputTopic() == null || f.getOutputTopic().isBlank()) {
        problems.add(where + ": 'output-topic' is required");
      } else if (f.getOutputTopic().contains("*") || f.getOutputTopic().contains(">")) {
        problems.add(where + ": 'output-topic' must be a concrete topic (no wildcards)");
      }
      FilterDefinition fd = f.getFilter();
      if (fd == null || (fd.hasSpel() == fd.hasSnsPolicy())) {
        problems.add(where + ": exactly one of 'filter.spel' or 'filter.sns-policy' must be set");
      }
    }
    if (!problems.isEmpty()) {
      throw new IllegalStateException("Invalid payload-filter configuration:\n  - " + String.join("\n  - ", problems));
    }
  }
}
