package com.solace.demo.payloadfilter.core.topic;

/**
 * Evaluates Solace SMF topic subscriptions against concrete topics. The test harness uses it to
 * work out which flows' input queues the broker will copy a published event to, i.e. which SNS
 * subscriptions receive the event before filtering.
 *
 * <ul>
 *   <li>{@code *} as a whole level matches exactly one level; {@code abc*} matches one level that
 *       starts with {@code abc}.
 *   <li>{@code >} as the last level matches one or more remaining levels.
 * </ul>
 */
public final class SolaceTopicMatcher {

  private SolaceTopicMatcher() {}

  public static boolean matches(String subscription, String topic) {
    String[] sub = subscription.split("/", -1);
    String[] top = topic.split("/", -1);
    for (int i = 0; i < sub.length; i++) {
      String s = sub[i];
      if (">".equals(s) && i == sub.length - 1) {
        return top.length > i;
      }
      if (i >= top.length) {
        return false;
      }
      if ("*".equals(s)) {
        continue;
      }
      if (s.endsWith("*")) {
        if (!top[i].startsWith(s.substring(0, s.length() - 1))) {
          return false;
        }
      } else if (!s.equals(top[i])) {
        return false;
      }
    }
    return sub.length == top.length;
  }
}
