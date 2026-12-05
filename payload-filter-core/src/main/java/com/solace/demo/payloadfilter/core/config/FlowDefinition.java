package com.solace.demo.payloadfilter.core.config;

import java.util.ArrayList;
import java.util.List;

/**
 * One <b>business flow</b>: the Solace equivalent of one SNS topic → SQS queue subscription that
 * has a payload-based filter policy.
 *
 * <pre>
 *  AWS                                       Solace (this demo)
 *  ---------------------------------------   ----------------------------------------------------
 *  SNS topic  (e.g. PlatformAuthorizations)  source topic(s)   psm/payments/platform-authorizations/v1
 *  SNS subscription                          FlowDefinition    (one MDK workflow)
 *  Subscription filter policy (MessageBody)  filter.spel | filter.sns-policy
 *  SQS queue                                 consumer-queues   (subscribed to output-topic)
 * </pre>
 *
 * <p>At runtime each flow becomes one MDK <em>workflow</em> with this pipeline:
 *
 * <pre>
 *  source-topics ──(topic subscription)──▶ input-queue ──▶ [MDK workflow + SpEL filter] ──▶ output-topic
 *                                                                                              │
 *                                                       consumer-queues (SQS-equivalents) ◀────┘
 * </pre>
 *
 * <p>The publisher is not affected in any way. It keeps publishing to the source topic without
 * knowing about flows, filters or consumer queues, and it does not add any filtering attributes.
 * Adding or changing a filter is a configuration change on the consumer side only.
 */
public class FlowDefinition {

  /** Unique, stable id of the flow, e.g. {@code cashmgt-earmark-cash-out}. Used in queue names, metrics and logs. */
  private String id;

  /** Whether this flow is deployed. A disabled flow creates no workflow and no bindings. */
  private boolean enabled = true;

  /** Owning team / consumer application (informational), e.g. {@code psm-cashmgt}. */
  private String owner;

  /** Free text description shown in logs and on the actuator endpoint. */
  private String description;

  /**
   * Solace topic subscriptions (wildcards allowed) the flow's input queue attracts. Usually the
   * single topic of the "SNS topic" being filtered, but several are allowed (e.g. FPS + BACS + SEPA).
   */
  private List<String> sourceTopics = new ArrayList<>();

  /** Optional explicit input queue name. Defaults to {@code defaults.input-queue-prefix + id}. */
  private String inputQueue;

  /** Topic that matching messages are republished to. Consumer queues subscribe to this topic. */
  private String outputTopic;

  /** The filter (SpEL or SNS policy). */
  private FilterDefinition filter = new FilterDefinition();

  /**
   * The SQS-equivalent queues that consume this flow's filtered output. The micro-integration itself
   * does not use this list. It is used by the test harness ({@code provision} mode) to create the
   * queues and add the {@code output-topic} subscription, and to verify delivery. Several queues
   * may subscribe to the same output topic (fan-out), exactly like several SQS queues subscribing to
   * one SNS topic.
   */
  private List<String> consumerQueues = new ArrayList<>();

  /** Per-flow override of {@link FlowDefaults#getOnError()}. */
  private OnErrorAction onError;

  /** Per-flow override of {@link FlowDefaults#getConsumerConcurrency()}. */
  private Integer consumerConcurrency;

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public boolean isEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  public String getOwner() {
    return owner;
  }

  public void setOwner(String owner) {
    this.owner = owner;
  }

  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  public List<String> getSourceTopics() {
    return sourceTopics;
  }

  public void setSourceTopics(List<String> sourceTopics) {
    this.sourceTopics = sourceTopics;
  }

  public String getInputQueue() {
    return inputQueue;
  }

  public void setInputQueue(String inputQueue) {
    this.inputQueue = inputQueue;
  }

  public String getOutputTopic() {
    return outputTopic;
  }

  public void setOutputTopic(String outputTopic) {
    this.outputTopic = outputTopic;
  }

  public FilterDefinition getFilter() {
    return filter;
  }

  public void setFilter(FilterDefinition filter) {
    this.filter = filter;
  }

  public List<String> getConsumerQueues() {
    return consumerQueues;
  }

  public void setConsumerQueues(List<String> consumerQueues) {
    this.consumerQueues = consumerQueues;
  }

  public OnErrorAction getOnError() {
    return onError;
  }

  public void setOnError(OnErrorAction onError) {
    this.onError = onError;
  }

  public Integer getConsumerConcurrency() {
    return consumerConcurrency;
  }

  public void setConsumerConcurrency(Integer consumerConcurrency) {
    this.consumerConcurrency = consumerConcurrency;
  }

  /** Effective input queue name after applying defaults. */
  public String resolveInputQueue(FlowDefaults defaults) {
    return (inputQueue != null && !inputQueue.isBlank()) ? inputQueue : defaults.getInputQueuePrefix() + id;
  }

  /** Effective on-error action after applying defaults. */
  public OnErrorAction resolveOnError(FlowDefaults defaults) {
    return onError != null ? onError : defaults.getOnError();
  }

  /** Effective consumer concurrency after applying defaults. */
  public int resolveConsumerConcurrency(FlowDefaults defaults) {
    return consumerConcurrency != null ? consumerConcurrency : defaults.getConsumerConcurrency();
  }
}
