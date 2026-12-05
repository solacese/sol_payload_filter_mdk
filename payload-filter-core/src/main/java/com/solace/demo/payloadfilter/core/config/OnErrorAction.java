package com.solace.demo.payloadfilter.core.config;

/**
 * What a business flow does when a message cannot be evaluated, e.g. the body is not valid JSON
 * or the SpEL expression throws at runtime.
 *
 * <p>Amazon SNS treats a message whose body is not valid JSON as <em>not matching</em> a
 * payload-based filter policy, so {@link #DROP} is the default and gives the same behaviour.
 */
public enum OnErrorAction {

  /** Treat the message as "not matching": it is acknowledged on the input queue and not republished (SNS behaviour). */
  DROP,

  /** Fail open: republish the message to the flow's output topic even though it could not be evaluated. */
  PASS,

  /**
   * Fail the message: the MDK framework applies its retry / NACK policy, so the message is redelivered
   * from the input queue and, once the queue's max-redelivery count is exhausted, it goes to the queue's
   * DMQ. Use this when every message must be explicitly accounted for.
   */
  FAIL
}
