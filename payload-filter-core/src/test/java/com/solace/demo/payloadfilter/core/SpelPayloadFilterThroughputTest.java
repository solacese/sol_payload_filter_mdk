package com.solace.demo.payloadfilter.core;

import static org.assertj.core.api.Assertions.assertThat;

import com.solace.demo.payloadfilter.core.sns.SnsFilterPolicyCompiler;
import com.solace.demo.payloadfilter.core.spel.SpelPayloadFilter;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * CPU budget check: parsing a realistic JSON body and evaluating a realistic filter must be cheap
 * enough that 1,000 msg/s per flow uses only a small fraction of one core.
 *
 * <p>This is a coarse in-process measurement, not a JMH benchmark. It runs as a unit test with a
 * very conservative threshold so it never fails on slow CI machines, but it prints the measured
 * rate so the numbers can be quoted in docs/05-performance.md.
 */
class SpelPayloadFilterThroughputTest {

  private static final byte[] BODY = """
      {"event_id":"7f1c","event_type":"platform-authorization","occurred_at":"2026-11-30T10:00:00Z",
       "data":{"authorization_id":"A-1","org_id":"ORG-0042","category":"AUTHORIZATION","operation":"CASH_OUT",
       "response_code":"00","processing_code":"110300","amount":250.75,"currency":"GBP",
       "metadata":{"channel":"ATM","corporate_metadata":{"earmark_id":"EM-99","cost_centre":"CC-7"}}}}"""
      .getBytes(StandardCharsets.UTF_8);

  @Test
  void parseAndEvaluateIsFarBelowOneMillisecond() {
    SpelPayloadFilter filter = SpelPayloadFilter.compile("bench", SnsFilterPolicyCompiler.compile("""
        {"event_type":["platform-authorization"],
         "data":{"category":["AUTHORIZATION"],"operation":["CASH_OUT"],"response_code":["00"],
                 "metadata":{"corporate_metadata":{"earmark_id":[{"exists":true}]}}}}"""));

    // warm-up (JIT)
    for (int i = 0; i < 50_000; i++) {
      filter.matchesPayload(BODY, Map.of());
    }
    int n = 200_000;
    long start = System.nanoTime();
    int matched = 0;
    for (int i = 0; i < n; i++) {
      if (filter.matchesPayload(BODY, Map.of())) {
        matched++;
      }
    }
    long elapsed = System.nanoTime() - start;
    double microsPerMsg = elapsed / 1_000.0 / n;
    double msgsPerSecPerCore = n / (elapsed / 1e9);
    System.out.printf("[throughput] parse+evaluate: %.2f us/msg  => ~%,.0f msg/s on one core (%d matched)%n",
        microsPerMsg, msgsPerSecPerCore, matched);

    assertThat(matched).isEqualTo(n);
    // 1,000 msg/s needs < 1,000 us per message on one core. Assert a much stricter 200 us.
    assertThat(microsPerMsg).isLessThan(200.0);
  }
}
