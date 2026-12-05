package com.solace.demo.payloadfilter.core.config;

/**
 * Defaults applied to every business flow unless the flow overrides them. Bound from
 * {@code payload-filter.defaults.*}.
 */
public class FlowDefaults {

  /**
   * Prefix used to derive each flow's input-queue name when the flow does not set
   * {@code input-queue} itself. Input queue = prefix + flow id.
   */
  private String inputQueuePrefix = "pf.in.";

  /**
   * If true, the micro-integration provisions its own input queues at start-up and adds the
   * flow's {@code source-topics} as topic subscriptions to them. This needs the client-username's
   * client-profile to allow guaranteed-endpoint creation. Set it to false in production, where queues
   * are normally created by operations (SEMP / Terraform / Event Portal).
   */
  private boolean provisionInputQueues = true;

  /** Behaviour when a message cannot be evaluated. */
  private OnErrorAction onError = OnErrorAction.DROP;

  /**
   * If true, every republished message gets a {@code pf_flow_id} user property holding the
   * business-flow id. Useful for tracing; it does not change the payload.
   */
  private boolean addFlowHeader = true;

  /**
   * MDK async workflow mode. The input message is ACKed only once the broker has confirmed the
   * republished message, but the workflow does not block on each confirmation. Required for high
   * throughput (1,000+ msg/s) against a remote broker.
   */
  private boolean publishAsync = true;

  /** MDK back-pressure threshold: the maximum number of in-flight (unconfirmed) publishes per flow. -1 disables it. */
  private long backPressureThreshold = 2000;

  /** Number of concurrent consumers on each input queue. Values above 1 can reorder messages. */
  private int consumerConcurrency = 1;

  public String getInputQueuePrefix() {
    return inputQueuePrefix;
  }

  public void setInputQueuePrefix(String inputQueuePrefix) {
    this.inputQueuePrefix = inputQueuePrefix;
  }

  public boolean isProvisionInputQueues() {
    return provisionInputQueues;
  }

  public void setProvisionInputQueues(boolean provisionInputQueues) {
    this.provisionInputQueues = provisionInputQueues;
  }

  public OnErrorAction getOnError() {
    return onError;
  }

  public void setOnError(OnErrorAction onError) {
    this.onError = onError;
  }

  public boolean isAddFlowHeader() {
    return addFlowHeader;
  }

  public void setAddFlowHeader(boolean addFlowHeader) {
    this.addFlowHeader = addFlowHeader;
  }

  public boolean isPublishAsync() {
    return publishAsync;
  }

  public void setPublishAsync(boolean publishAsync) {
    this.publishAsync = publishAsync;
  }

  public long getBackPressureThreshold() {
    return backPressureThreshold;
  }

  public void setBackPressureThreshold(long backPressureThreshold) {
    this.backPressureThreshold = backPressureThreshold;
  }

  public int getConsumerConcurrency() {
    return consumerConcurrency;
  }

  public void setConsumerConcurrency(int consumerConcurrency) {
    this.consumerConcurrency = consumerConcurrency;
  }
}
