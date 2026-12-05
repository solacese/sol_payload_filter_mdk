package com.solace.demo.payloadfilter.core.config;

/**
 * The filter of one business flow. It is the Solace equivalent of an SNS <em>subscription filter
 * policy</em> with {@code FilterPolicyScope = MessageBody}.
 *
 * <p>Exactly one of the two styles must be configured:
 *
 * <ul>
 *   <li>{@code spel}: a Spring Expression Language (SpEL) boolean expression evaluated against
 *       the message body. Gives full expressiveness: AND, OR, NOT, arithmetic, comparisons across
 *       fields, and so on. Example:
 *       <pre>{@code
 * anyOf('event_type', 'platform-authorization')
 *   and anyOf('data.category', 'AUTHORIZATION')
 *   and exists('data.metadata.corporate_metadata.earmark_id')
 *       }</pre>
 *   <li>{@code sns-policy}: an SNS filter policy (JSON), copied verbatim from the AWS
 *       subscription. At start-up it is compiled into the equivalent SpEL expression, which is then
 *       logged and exposed on the {@code /actuator/payloadfilters} endpoint, so the conversion is
 *       visible.
 * </ul>
 */
public class FilterDefinition {

  /** SpEL boolean expression evaluated against {@code FilterMessage} (see docs/03-filter-reference.md). */
  private String spel;

  /** SNS subscription filter policy (JSON, MessageBody scope). Compiled to SpEL at start-up. */
  private String snsPolicy;

  public String getSpel() {
    return spel;
  }

  public void setSpel(String spel) {
    this.spel = spel;
  }

  public String getSnsPolicy() {
    return snsPolicy;
  }

  public void setSnsPolicy(String snsPolicy) {
    this.snsPolicy = snsPolicy;
  }

  public boolean hasSpel() {
    return spel != null && !spel.isBlank();
  }

  public boolean hasSnsPolicy() {
    return snsPolicy != null && !snsPolicy.isBlank();
  }
}
