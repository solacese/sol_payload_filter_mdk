package com.solace.demo.payloadfilter.harness;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;

/**
 * Generates realistic, deterministic (seeded) PSM domain events for the source topics.
 *
 * <p>The publishers it simulates know nothing about the consumers' filters. Each event is just the
 * producer's normal JSON document on its normal topic. The value distributions are chosen so that
 * every demo flow matches a meaningful share of its input (roughly 2% to 85%), which exercises
 * both the "publish" and the "drop" paths heavily.
 *
 * <table>
 *   <caption>Event types</caption>
 *   <tr><th>type key</th><th>topic</th><th>producer</th></tr>
 *   <tr><td>platform-authorizations</td><td>psm/payments/platform-authorizations/v1</td><td>psm-payments</td></tr>
 *   <tr><td>account-status-changes</td><td>psm/accounts/status-changes/v1</td><td>psm-accounts</td></tr>
 *   <tr><td>transactions</td><td>psm/transactions/transactions/v1</td><td>psm-transactions</td></tr>
 *   <tr><td>availables</td><td>psm/rules/availables/v1</td><td>psm-rules</td></tr>
 *   <tr><td>instantpay-fps / -bacs / -sepa</td><td>psm/instantpay/{fps|bacs|sepa}/v1</td><td>psm-instantpay</td></tr>
 * </table>
 */
public final class EventGenerator {

  /** One generated event. {@code body == null} means a deliberately malformed (non-JSON) message. */
  public record SourceEvent(String type, String topic, Map<String, Object> body, String rawText) {}

  public static final Map<String, String> TOPICS = new LinkedHashMap<>();

  static {
    TOPICS.put("platform-authorizations", "psm/payments/platform-authorizations/v1");
    TOPICS.put("account-status-changes", "psm/accounts/status-changes/v1");
    TOPICS.put("transactions", "psm/transactions/transactions/v1");
    TOPICS.put("availables", "psm/rules/availables/v1");
    TOPICS.put("instantpay-fps", "psm/instantpay/fps/v1");
    TOPICS.put("instantpay-bacs", "psm/instantpay/bacs/v1");
    TOPICS.put("instantpay-sepa", "psm/instantpay/sepa/v1");
  }

  private static final Map<String, Integer> DEFAULT_MIX = Map.of(
      "platform-authorizations", 40, "account-status-changes", 10, "transactions", 25, "availables", 15,
      "instantpay-fps", 4, "instantpay-bacs", 3, "instantpay-sepa", 3);

  private final SplittableRandom rnd;
  private final String[] types;
  private final int[] cumulative;
  private final double invalidJsonRatio;
  private long counter;

  public EventGenerator(long seed, Map<String, Integer> mix, double invalidJsonRatio) {
    this.rnd = new SplittableRandom(seed);
    Map<String, Integer> m = (mix == null || mix.isEmpty()) ? DEFAULT_MIX : mix;
    List<String> t = new ArrayList<>();
    List<Integer> c = new ArrayList<>();
    int sum = 0;
    for (String type : TOPICS.keySet()) {
      int w = m.getOrDefault(type, 0);
      if (w > 0) {
        sum += w;
        t.add(type);
        c.add(sum);
      }
    }
    if (t.isEmpty()) {
      throw new IllegalArgumentException("harness.traffic-mix has no positive weight for any known type " + TOPICS.keySet());
    }
    this.types = t.toArray(String[]::new);
    this.cumulative = c.stream().mapToInt(Integer::intValue).toArray();
    this.invalidJsonRatio = invalidJsonRatio;
  }

  /** Next random event according to the traffic mix. */
  public SourceEvent next() {
    int r = rnd.nextInt(cumulative[cumulative.length - 1]);
    String type = types[0];
    for (int i = 0; i < cumulative.length; i++) {
      if (r < cumulative[i]) {
        type = types[i];
        break;
      }
    }
    if (invalidJsonRatio > 0 && rnd.nextDouble() < invalidJsonRatio) {
      return new SourceEvent(type, TOPICS.get(type), null, "LEGACY|NOT-JSON|" + (++counter) + "|binary-ish payload");
    }
    return new SourceEvent(type, TOPICS.get(type), body(type), null);
  }

  /** A fresh body of the given type. */
  public Map<String, Object> body(String type) {
    counter++;
    return switch (type) {
      case "platform-authorizations" -> platformAuthorization();
      case "account-status-changes" -> accountStatusChange();
      case "transactions" -> transaction();
      case "availables" -> available();
      case "instantpay-fps" -> instantPay("FPS", "GBP");
      case "instantpay-bacs" -> instantPay("BACS", "GBP");
      case "instantpay-sepa" -> instantPay("SEPA", "EUR");
      default -> throw new IllegalArgumentException("unknown event type " + type);
    };
  }

  // ---------------------------------------------------------------------------------------------

  private Map<String, Object> envelope(String eventType) {
    Map<String, Object> e = new LinkedHashMap<>();
    e.put("event_id", String.format("evt-%016x", rnd.nextLong()));
    e.put("event_type", eventType);
    e.put("occurred_at", Instant.now().toString());
    e.put("schema_version", "1.4.0");
    return e;
  }

  private Map<String, Object> platformAuthorization() {
    Map<String, Object> e = envelope(rnd.nextInt(100) < 95 ? "platform-authorization" : "platform-authorization-advice");
    Map<String, Object> d = new LinkedHashMap<>();
    d.put("authorization_id", "AUTH-" + counter);
    d.put("org_id", orgId());
    d.put("category", pick(new String[] {"AUTHORIZATION", "CLEARING", "REVERSAL"}, new int[] {70, 15, 15}));
    d.put("operation", pick(new String[] {"CASH_OUT", "PURCHASE", "CASH_IN", "REFUND"}, new int[] {30, 50, 10, 10}));
    d.put("response_code", pick(new String[] {"00", "05", "51"}, new int[] {85, 8, 7}));
    d.put("processing_code", pick(new String[] {"110300", "000000", "010000"}, new int[] {20, 60, 20}));
    d.put("amount", Math.round(rnd.nextDouble(1, 5000) * 100) / 100.0);
    d.put("currency", rnd.nextBoolean() ? "GBP" : "EUR");
    Map<String, Object> corporate = new LinkedHashMap<>();
    corporate.put("cost_centre", "CC-" + rnd.nextInt(1, 40));
    if (rnd.nextInt(100) < 30) {
      corporate.put("earmark_id", "EM-" + rnd.nextInt(100_000));
    }
    Map<String, Object> metadata = new LinkedHashMap<>();
    metadata.put("channel", pick(new String[] {"ATM", "POS", "ECOM"}, new int[] {30, 40, 30}));
    metadata.put("corporate_metadata", corporate);
    d.put("metadata", metadata);
    e.put("data", d);
    return e;
  }

  private Map<String, Object> accountStatusChange() {
    Map<String, Object> e = envelope("account-status-change");
    Map<String, Object> d = new LinkedHashMap<>();
    d.put("account_id", "ACC-" + rnd.nextInt(1_000_000));
    d.put("org_id", orgId());
    d.put("previous_status", Map.of("status", "ACTIVE"));
    d.put("new_status", Map.of("status", pick(new String[] {"ACTIVE", "SUSPENDED", "CLOSED", "PURGE"}, new int[] {40, 20, 20, 20}),
        "changed_by", "ops-" + rnd.nextInt(20)));
    d.put("reason", "scheduled-lifecycle");
    e.put("data", d);
    return e;
  }

  private Map<String, Object> transaction() {
    Map<String, Object> e = envelope("transaction");
    Map<String, Object> d = new LinkedHashMap<>();
    d.put("transaction_id", "TX-" + counter);
    d.put("org_id", orgId());
    d.put("transaction_type", Map.of("code", "TT" + rnd.nextInt(10, 99),
        "is_credit", rnd.nextInt(100) < 40, "statement_post", rnd.nextInt(100) < 70));
    d.put("program", Map.of("program_type_id", rnd.nextInt(1, 7), "name", "PROGRAM-" + rnd.nextInt(1, 30)));
    int originDraw = rnd.nextInt(100);
    if (originDraw >= 5) { // 5% of transactions carry no origin at all: anything-but does NOT match a missing key
      d.put("origin", pick(new String[] {"NETWORK", "MANUAL", "API", "MIGRATION"}, new int[] {50, 15, 20, 15}));
    }
    d.put("amount", Math.round(rnd.nextDouble(1, 2500) * 100) / 100.0);
    e.put("data", d);
    return e;
  }

  private Map<String, Object> available() {
    Map<String, Object> e = envelope("available-balance-updated");
    Map<String, Object> d = new LinkedHashMap<>();
    d.put("account_id", "ACC-" + rnd.nextInt(1_000_000));
    d.put("org_id", orgId());
    d.put("caller", pick(new String[] {"NETWORK-TRANSACTIONS-API", "CORE-BANKING", "CARD-ISSUING", "BACKOFFICE-UI"},
        new int[] {50, 20, 15, 15}));
    d.put("available_balance", Math.round(rnd.nextDouble(-500, 250_000) * 100) / 100.0);
    d.put("currency", "GBP");
    e.put("data", d);
    return e;
  }

  private Map<String, Object> instantPay(String domain, String currency) {
    String eventType = pick(new String[] {"payment.received.credit", "payment.received.return", "payment.sent",
        "payment.settled", "payment.failed", "payment.rejected"}, new int[] {30, 5, 30, 20, 10, 5});
    Map<String, Object> e = envelope(eventType);
    e.put("domain", domain);
    Map<String, Object> d = new LinkedHashMap<>();
    d.put("payment_id", domain + "-" + counter);
    // Mostly small payments with a long tail of high values.
    double amount = rnd.nextInt(100) < 85 ? rnd.nextDouble(1, 5000) : rnd.nextDouble(5000, 60_000);
    d.put("amount", Math.round(amount * 100) / 100.0);
    d.put("currency", currency);
    d.put("scheme_reference", domain.charAt(0) + Long.toString(Math.abs(rnd.nextLong()), 36));
    e.put("data", d);
    return e;
  }

  /** 300 organisations, Zipf-like so that the key accounts (low ids) are well represented. */
  private String orgId() {
    int id = (int) Math.min(300, 1 + Math.floor(Math.pow(rnd.nextDouble(), 2.2) * 300));
    return String.format("ORG-%04d", id);
  }

  private String pick(String[] values, int[] weights) {
    int total = 0;
    for (int w : weights) {
      total += w;
    }
    int r = rnd.nextInt(total);
    for (int i = 0; i < values.length; i++) {
      r -= weights[i];
      if (r < 0) {
        return values[i];
      }
    }
    return values[values.length - 1];
  }
}
