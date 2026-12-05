package com.solace.demo.payloadfilter.harness;

import com.solace.demo.payloadfilter.core.PayloadFilters;
import com.solace.demo.payloadfilter.harness.FlowCatalog.Flow;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Collects the results of a load test and renders them as Markdown (printed and saved under
 * {@code reports/}).
 *
 * <p><b>Verdict.</b> The run PASSES only if all of these hold:
 *
 * <ol>
 *   <li>the publisher achieved at least {@code min-rate-ratio} (default 97%) of the target rate;
 *   <li>the broker ACKed every published message (no NACKs);
 *   <li>every consumer queue received exactly the expected set of messages: zero missing, zero
 *       unexpected (a message the filter should have dropped) and zero duplicates;
 *   <li>all expected deliveries arrived within the drain timeout (the MI kept up).
 * </ol>
 */
final class LoadTestReport {

  private final String runId;
  private final HarnessProperties props;
  private final String broker;
  private final FlowCatalog catalog;

  long published;
  double publishSeconds;
  long acked;
  long nacked;
  double meanPublishAckMillis;
  long expectedTotal;
  double drainSeconds;
  boolean drained;
  boolean miReachable;
  Map<String, long[]> perFlow = new LinkedHashMap<>();
  Map<String, Long> perTopic = new LinkedHashMap<>();
  final Map<String, MiActuatorClient.FlowCounters> miDelta = new LinkedHashMap<>();
  final List<QueueResult> queues = new ArrayList<>();
  long[] allLatencies = new long[0];

  record QueueResult(String queue, List<String> flows, long expected, long received, long missing, long unexpected,
      long duplicates, long stale, long withFlowHeader, long[] latencies, double activeSeconds) {}

  LoadTestReport(String runId, HarnessProperties props, String broker, FlowCatalog catalog) {
    this.runId = runId;
    this.props = props;
    this.broker = broker;
    this.catalog = catalog;
  }

  void collectQueueResults(ConsumerFleet fleet, List<String> queueNames, byte[][] expectedBySeq, int published,
      long startNanos) {
    List<long[]> latencyArrays = new ArrayList<>();
    for (int qi = 0; qi < queueNames.size(); qi++) {
      String q = queueNames.get(qi);
      ConsumerFleet.QueueStats s = fleet.stats().get(q);
      long expected = 0;
      long missing = 0;
      long unexpected = 0;
      long duplicates = 0;
      for (int seq = 0; seq < published; seq++) {
        int exp = expectedBySeq[qi][seq];
        int got = s.countFor(seq);
        expected += exp;
        if (got < exp) {
          missing += exp - got;
        } else if (got > exp) {
          if (exp == 0) {
            unexpected += got;
          } else {
            duplicates += got - exp;
          }
        }
      }
      long[] lat = s.sortedLatencies();
      latencyArrays.add(lat);
      double active = s.lastReceiveNanos.get() == 0 ? 0 : (s.lastReceiveNanos.get() - startNanos) / 1e9;
      queues.add(new QueueResult(q, catalog.flowsFeeding(q).stream().map(Flow::id).toList(), expected, s.received(),
          missing, unexpected, duplicates, s.stale(), s.withFlowHeader(), lat, active));
    }
    int total = latencyArrays.stream().mapToInt(a -> a.length).sum();
    allLatencies = new long[total];
    int pos = 0;
    for (long[] a : latencyArrays) {
      System.arraycopy(a, 0, allLatencies, pos, a.length);
      pos += a.length;
    }
    java.util.Arrays.sort(allLatencies);
  }

  double achievedRate() {
    return publishSeconds == 0 ? 0 : published / publishSeconds;
  }

  boolean rateOk() {
    return achievedRate() >= props.getLoad().getRate() * props.getLoad().getMinRateRatio();
  }

  boolean deliveriesExact() {
    return queues.stream().allMatch(q -> q.missing() == 0 && q.unexpected() == 0 && q.duplicates() == 0);
  }

  boolean passed() {
    return rateOk() && nacked == 0 && acked == published && deliveriesExact() && drained;
  }

  String markdown() {
    StringBuilder m = new StringBuilder();
    HarnessProperties.Load cfg = props.getLoad();
    long miInputCopies = perFlow.values().stream().mapToLong(c -> c[0]).sum();
    long miMatches = perFlow.values().stream().mapToLong(c -> c[1]).sum();
    long delivered = queues.stream().mapToLong(QueueResult::received).sum();

    m.append("# Payload Filter Micro-Integration: load test report\n\n");
    m.append("| | |\n|---|---|\n");
    m.append("| Run id | `").append(runId).append("` |\n");
    m.append("| Date | ").append(LocalDateTime.now().withNano(0)).append(" |\n");
    m.append("| Broker | `").append(broker).append("` |\n");
    m.append("| Target rate | ").append(cfg.getRate()).append(" msg/s for ").append(cfg.getDuration().toSeconds()).append(" s |\n");
    m.append("| Message type | ").append(props.getMessageType()).append(" (persistent / guaranteed) |\n");
    m.append("| Business flows | ").append(catalog.flows().size()).append(" (= MDK workflows) |\n");
    m.append("| Consumer queues | ").append(queues.size()).append(" (SQS equivalents) |\n");
    m.append("| **Verdict** | **").append(passed() ? "PASS" : "FAIL").append("** |\n\n");

    m.append("## Checks\n\n");
    m.append(check(rateOk(), String.format("Publisher sustained %.1f msg/s (target %d, minimum %.0f%%)",
        achievedRate(), cfg.getRate(), cfg.getMinRateRatio() * 100)));
    m.append(check(nacked == 0 && acked == published, String.format("Broker acknowledged %,d / %,d published messages (%d NACKs)",
        acked, published, nacked)));
    m.append(check(deliveriesExact(), String.format("Exact delivery: %,d expected, %,d delivered; missing %d, unexpected %d, duplicates %d",
        expectedTotal, delivered, queues.stream().mapToLong(QueueResult::missing).sum(),
        queues.stream().mapToLong(QueueResult::unexpected).sum(), queues.stream().mapToLong(QueueResult::duplicates).sum())));
    m.append(check(drained, String.format("Micro-integration kept up: backlog drained %.1f s after publishing stopped (timeout %d s)",
        drainSeconds, cfg.getDrainTimeout().toSeconds())));
    m.append('\n');

    m.append("## Throughput\n\n");
    m.append("| Stage | Messages | Rate (msg/s) |\n|---|---:|---:|\n");
    m.append(String.format("| Published to source topics | %,d | %.1f |%n", published, achievedRate()));
    m.append(String.format("| Copies fanned out by the broker to MI input queues (MI ingress) | %,d | %.1f |%n",
        miInputCopies, miInputCopies / publishSeconds));
    m.append(String.format("| Accepted by flow filters and republished (MI egress) | %,d | %.1f |%n",
        miMatches, miMatches / publishSeconds));
    m.append(String.format("| Delivered to consumer queues (incl. fan-out) | %,d | %.1f |%n", delivered, delivered / publishSeconds));
    m.append(String.format("%nMean publisher ACK latency (publisher → broker → ACK): %.1f ms%n%n", meanPublishAckMillis));

    m.append("### Source traffic mix\n\n| Source topic | Published |\n|---|---:|\n");
    perTopic.forEach((t, n) -> m.append(String.format("| `%s` | %,d |%n", t, n)));
    m.append('\n');

    m.append("## Per business flow\n\n");
    m.append("*input* = copies of source events delivered to the flow's input queue; *expected match* = computed by the "
        + "harness oracle; *MI* columns = the micro-integration's own counters for this run (from `/actuator/payloadfilters`).\n\n");
    m.append("| Flow | Filter | Input | Expected match | Selectivity | MI evaluated | MI matched | MI filtered out | MI errors | MI eval µs |\n");
    m.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|\n");
    for (Flow f : catalog.flows()) {
      long[] c = perFlow.getOrDefault(f.id(), new long[3]);
      MiActuatorClient.FlowCounters mi = miDelta.get(f.id());
      m.append(String.format("| `%s` | %s | %,d | %,d | %.1f%% | %s | %s | %s | %s | %s |%n", f.id(), PayloadFilters.filterType(f.def()),
          c[0], c[1], c[0] == 0 ? 0 : 100.0 * c[1] / c[0],
          mi == null ? "n/a" : String.format("%,d", mi.evaluated()),
          mi == null ? "n/a" : (mi.matched() == c[1] ? String.format("%,d ✓", mi.matched()) : String.format("%,d ✗", mi.matched())),
          mi == null ? "n/a" : String.format("%,d", mi.filteredOut()),
          mi == null ? "n/a" : String.format("%,d", mi.errors()),
          mi == null ? "n/a" : String.format("%.1f", mi.meanEvaluationMicros())));
    }
    if (!miReachable) {
      m.append("\n_MI actuator not reachable: MI-side counters not available._\n");
    }
    m.append('\n');

    m.append("## Per consumer queue (SQS equivalents)\n\n");
    m.append("| Queue | Fed by flow | Expected | Received | Missing | Unexpected | Duplicates | pf_flow_id header | p50 ms | p95 ms | p99 ms | max ms |\n");
    m.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n");
    for (QueueResult q : queues) {
      m.append(String.format("| `%s` | %s | %,d | %,d | %d | %d | %d | %s | %s | %s | %s | %s |%n", q.queue(),
          String.join(", ", q.flows()), q.expected(), q.received(), q.missing(), q.unexpected(), q.duplicates(),
          q.received() == 0 ? "-" : String.format("%.0f%%", 100.0 * q.withFlowHeader() / q.received()),
          pct(q.latencies(), 50), pct(q.latencies(), 95), pct(q.latencies(), 99), pct(q.latencies(), 100)));
    }
    long stale = queues.stream().mapToLong(QueueResult::stale).sum();
    if (stale > 0) {
      m.append(String.format("%n_%,d stale message(s) from earlier runs were found on the queues and ignored._%n", stale));
    }

    m.append("\n## End-to-end latency (all deliveries)\n\n");
    m.append("Publisher send → broker → MI input queue → MI filter → republish → broker → consumer queue → consumer.\n\n");
    m.append("| p50 | p90 | p95 | p99 | p99.9 | max |\n|---:|---:|---:|---:|---:|---:|\n");
    m.append(String.format("| %s ms | %s ms | %s ms | %s ms | %s ms | %s ms |%n%n", pct(allLatencies, 50), pct(allLatencies, 90),
        pct(allLatencies, 95), pct(allLatencies, 99), pct(allLatencies, 99.9), pct(allLatencies, 100)));
    m.append("Note: with a cloud broker, latency is dominated by network round trips (the message crosses the WAN four times: "
        + "publish, MI consume, MI republish, consumer receive). The filter itself costs a few microseconds per message.\n");
    return m.toString();
  }

  private static String check(boolean ok, String text) {
    return (ok ? "- ✅ " : "- ❌ ") + text + "\n";
  }

  private static String pct(long[] sortedMicros, double p) {
    if (sortedMicros.length == 0) {
      return "-";
    }
    int idx = (int) Math.min(sortedMicros.length - 1, Math.ceil(p / 100.0 * sortedMicros.length) - 1);
    return String.format("%.1f", sortedMicros[Math.max(0, idx)] / 1000.0);
  }

  String write() throws IOException {
    Path dir = Path.of(props.getReportDir());
    Files.createDirectories(dir);
    Path file = dir.resolve(runId + ".md");
    Files.writeString(file, markdown());
    return file.toAbsolutePath().normalize().toString();
  }
}
