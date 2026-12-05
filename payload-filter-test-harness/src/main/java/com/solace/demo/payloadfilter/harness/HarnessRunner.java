package com.solace.demo.payloadfilter.harness;

import com.solace.demo.payloadfilter.core.PayloadFilters;
import com.solace.demo.payloadfilter.core.config.PayloadFilterConfig;
import com.solace.demo.payloadfilter.harness.EventGenerator.SourceEvent;
import com.solace.demo.payloadfilter.harness.FlowCatalog.Flow;
import com.solacesystems.jcsmp.JCSMPSession;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.LockSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Implements the harness modes: validate, provision, samples, load, cleanup. */
public final class HarnessRunner {

  private static final Logger LOG = LoggerFactory.getLogger(HarnessRunner.class);

  private final HarnessProperties props;
  private final SolaceSessions sessions;
  private final PayloadFilterConfig flowConfig;
  private int exitCode;

  HarnessRunner(HarnessProperties props, SolaceSessions sessions, PayloadFilterConfig flowConfig) {
    this.props = props;
    this.sessions = sessions;
    this.flowConfig = flowConfig;
  }

  int exitCode() {
    return exitCode;
  }

  void run() throws Exception {
    if (flowConfig.getFlows().isEmpty()) {
      throw new IllegalStateException("No flows found under payload-filter.flows. Run the harness from the project root "
          + "so that ./config/harness.yml and ./config/payload-filter-flows.yml are found.");
    }
    FlowCatalog catalog = new FlowCatalog(flowConfig);
    String mode = props.getMode().toLowerCase();
    LOG.info("harness mode '{}' with {} enabled flow(s) and {} consumer queue(s)", mode, catalog.flows().size(),
        catalog.consumerQueues().size());
    switch (mode) {
      case "validate" -> validate(catalog);
      case "provision" -> provision(catalog);
      case "samples" -> samples(catalog);
      case "load" -> load(catalog);
      case "cleanup" -> cleanup(catalog);
      default -> throw new IllegalArgumentException("unknown harness.mode '" + mode + "' (validate|provision|samples|load|cleanup)");
    }
  }

  // =============================================================================================
  // validate: offline
  // =============================================================================================

  private void validate(FlowCatalog catalog) {
    int n = 20_000;
    EventGenerator gen = new EventGenerator(props.getSeed(), props.getTrafficMix(), 0);
    Map<String, long[]> perFlow = new LinkedHashMap<>(); // [copies, matches]
    catalog.flows().forEach(f -> perFlow.put(f.id(), new long[2]));
    for (int i = 0; i < n; i++) {
      SourceEvent ev = gen.next();
      for (Flow f : catalog.subscribedFlows(ev.topic())) {
        long[] c = perFlow.get(f.id());
        c[0]++;
        if (f.filter().matches(ev.body(), Map.of())) {
          c[1]++;
        }
      }
    }
    StringBuilder sb = new StringBuilder();
    sb.append("\nAll ").append(catalog.flows().size()).append(" flow filters compiled successfully.\n");
    sb.append("Expected selectivity over ").append(n).append(" generated source events (seed ").append(props.getSeed()).append("):\n\n");
    sb.append(String.format("| %-60s | %-10s | %9s | %9s | %7s |%n", "flow", "filter", "input", "matched", "rate"));
    sb.append("|").append("-".repeat(62)).append("|").append("-".repeat(12)).append("|").append("-".repeat(11))
        .append("|").append("-".repeat(11)).append("|").append("-".repeat(9)).append("|\n");
    for (Flow f : catalog.flows()) {
      long[] c = perFlow.get(f.id());
      sb.append(String.format("| %-60s | %-10s | %9d | %9d | %6.1f%% |%n", f.id(), PayloadFilters.filterType(f.def()),
          c[0], c[1], c[0] == 0 ? 0 : 100.0 * c[1] / c[0]));
    }
    sb.append("\nEffective SpEL per flow:\n");
    for (Flow f : catalog.flows()) {
      sb.append("  ").append(f.id()).append(":\n      ")
          .append(f.filter().getExpressionString().replace("\n", "\n      ")).append('\n');
    }
    LOG.info(sb.toString());
  }

  // =============================================================================================
  // provision / cleanup
  // =============================================================================================

  private void provision(FlowCatalog catalog) throws Exception {
    JCSMPSession session = sessions.connect("admin");
    try {
      provisionQueues(session, catalog);
    } finally {
      session.closeSession();
    }
  }

  private void provisionQueues(JCSMPSession session, FlowCatalog catalog) throws Exception {
    QueueProvisioner p = new QueueProvisioner(session);
    LOG.info("Provisioning consumer queues (SQS equivalents) on {}", sessions.describe());
    for (String q : catalog.consumerQueues()) {
      p.ensureQueue(q, catalog.subscriptionsOf(q));
    }
    if (props.isIncludeInputQueues()) {
      LOG.info("Provisioning MI input queues");
      for (Flow f : catalog.flows()) {
        p.ensureQueue(f.def().resolveInputQueue(flowConfig.getDefaults()), f.def().getSourceTopics());
      }
    }
  }

  private void cleanup(FlowCatalog catalog) throws Exception {
    JCSMPSession session = sessions.connect("admin");
    try {
      QueueProvisioner p = new QueueProvisioner(session);
      for (String q : catalog.consumerQueues()) {
        p.deleteQueue(q);
      }
      if (props.isIncludeInputQueues()) {
        for (Flow f : catalog.flows()) {
          p.deleteQueue(f.def().resolveInputQueue(flowConfig.getDefaults()));
        }
      }
    } finally {
      session.closeSession();
    }
  }

  // =============================================================================================
  // samples: curated, explained events
  // =============================================================================================

  private record Sample(String label, String type, Map<String, Object> body, String rawText) {}

  private void samples(FlowCatalog catalog) throws Exception {
    List<Sample> samples = curatedSamples();
    String runId = "samples-" + System.currentTimeMillis();
    Map<Integer, Set<String>> actual = new ConcurrentHashMap<>();
    JCSMPSession consumerSession = sessions.connect("consumers");
    JCSMPSession publisherSession = sessions.connect("publisher");
    try {
      provisionQueues(consumerSession, catalog);
      try (ConsumerFleet fleet = new ConsumerFleet(consumerSession, runId, samples.size() + 1, catalog.consumerQueues(),
              (queue, seq, flowHeader, body) -> actual.computeIfAbsent(seq, k -> ConcurrentHashMap.newKeySet()).add(queue));
          LoadPublisher publisher = new LoadPublisher(publisherSession, props.getMessageType())) {

        Map<Integer, Set<String>> expected = new LinkedHashMap<>();
        for (int seq = 0; seq < samples.size(); seq++) {
          Sample s = samples.get(seq);
          String topic = EventGenerator.TOPICS.get(s.type());
          Set<String> exp = new TreeSet<>();
          if (s.body() != null) {
            for (Flow f : catalog.acceptingFlows(topic, s.body())) {
              exp.addAll(f.def().getConsumerQueues());
            }
            s.body().put("_harness", Map.of("run", runId, "seq", seq, "sent_us", EpochMicros.now()));
          }
          expected.put(seq, exp);
          publisher.publish(topic, s.body(), s.rawText(), seq);
        }
        publisher.awaitAcks(10_000);
        long expectedTotal = expected.values().stream().mapToLong(Set::size).sum();
        long deadline = System.currentTimeMillis() + 15_000;
        while (fleet.totalReceived() < expectedTotal && System.currentTimeMillis() < deadline) {
          LockSupport.parkNanos(100_000_000);
        }
        LockSupport.parkNanos(2_000_000_000L); // grace period: catch unexpected deliveries

        StringBuilder sb = new StringBuilder("\n\nSAMPLE EVENTS: which consumer queues received each event\n");
        sb.append("(expected = computed from the flow filters; received = what actually arrived through the broker + MI)\n\n");
        boolean allOk = true;
        for (int seq = 0; seq < samples.size(); seq++) {
          Sample s = samples.get(seq);
          Set<String> exp = expected.get(seq);
          Set<String> got = new TreeSet<>(actual.getOrDefault(seq, Set.of()));
          boolean ok = exp.equals(got);
          allOk &= ok;
          sb.append(String.format("%s #%02d %s%n", ok ? "[ OK ]" : "[FAIL]", seq, s.label()));
          sb.append("        topic    : ").append(EventGenerator.TOPICS.get(s.type())).append('\n');
          sb.append("        expected : ").append(exp.isEmpty() ? "(no queue: filtered out by every flow)" : exp).append('\n');
          if (!ok) {
            sb.append("        received : ").append(got).append('\n');
          }
        }
        sb.append(allOk ? "\nRESULT: all samples were delivered exactly as the filter policies dictate.\n"
            : "\nRESULT: MISMATCH. Is the micro-integration running with the same payload-filter-flows.yml?\n");
        LOG.info(sb.toString());
        exitCode = allOk ? 0 : 1;
      }
    } finally {
      publisherSession.closeSession();
      consumerSession.closeSession();
    }
  }

  private List<Sample> curatedSamples() {
    EventGenerator g = new EventGenerator(props.getSeed(), null, 0);
    List<Sample> s = new ArrayList<>();
    String pa = "platform-authorizations";
    s.add(new Sample("Approved CASH_OUT authorization WITH earmark, key-account org ORG-0002", pa,
        Bodies.with(g.body(pa), "event_type", "platform-authorization", "data.category", "AUTHORIZATION",
            "data.operation", "CASH_OUT", "data.response_code", "00", "data.processing_code", "000000",
            "data.org_id", "ORG-0002", "data.metadata.corporate_metadata.earmark_id", "EM-4711"), null));
    s.add(new Sample("Approved CASH_OUT authorization WITHOUT earmark (exists:true fails), org ORG-0150", pa,
        Bodies.without(Bodies.with(g.body(pa), "event_type", "platform-authorization", "data.category", "AUTHORIZATION",
            "data.operation", "CASH_OUT", "data.response_code", "00", "data.processing_code", "000000",
            "data.org_id", "ORG-0150"), "data.metadata.corporate_metadata.earmark_id"), null));
    s.add(new Sample("Declined (51) CASH_OUT authorization, org ORG-0150", pa,
        Bodies.with(g.body(pa), "event_type", "platform-authorization", "data.category", "AUTHORIZATION",
            "data.operation", "CASH_OUT", "data.response_code", "51", "data.processing_code", "000000",
            "data.org_id", "ORG-0150"), null));
    s.add(new Sample("PURCHASE authorization with processing_code 110300 (interest-bearing account), org ORG-0150", pa,
        Bodies.with(g.body(pa), "event_type", "platform-authorization", "data.category", "AUTHORIZATION",
            "data.operation", "PURCHASE", "data.response_code", "00", "data.processing_code", "110300",
            "data.org_id", "ORG-0150"), null));
    s.add(new Sample("Account status changed to PURGE (fan-out to 2 queues)", "account-status-changes",
        Bodies.with(g.body("account-status-changes"), "data.new_status.status", "PURGE"), null));
    s.add(new Sample("Account status changed to SUSPENDED", "account-status-changes",
        Bodies.with(g.body("account-status-changes"), "data.new_status.status", "SUSPENDED"), null));
    s.add(new Sample("Credit, statement-posting transaction, origin NETWORK, program type 2", "transactions",
        Bodies.with(g.body("transactions"), "data.transaction_type.is_credit", true, "data.transaction_type.statement_post", true,
            "data.origin", "NETWORK", "data.program.program_type_id", 2), null));
    s.add(new Sample("Same transaction but origin MIGRATION (anything-but excludes it)", "transactions",
        Bodies.with(g.body("transactions"), "data.transaction_type.is_credit", true, "data.transaction_type.statement_post", true,
            "data.origin", "MIGRATION", "data.program.program_type_id", 2), null));
    s.add(new Sample("Credit transaction with NO origin field (anything-but never matches a missing key)", "transactions",
        Bodies.without(Bodies.with(g.body("transactions"), "data.transaction_type.is_credit", true,
            "data.transaction_type.statement_post", true, "data.program.program_type_id", 2), "data.origin"), null));
    s.add(new Sample("Available balance updated by CORE-BANKING", "availables",
        Bodies.with(g.body("availables"), "data.caller", "CORE-BANKING", "data.org_id", "ORG-0150"), null));
    s.add(new Sample("Available balance updated by NETWORK-TRANSACTIONS-API (excluded)", "availables",
        Bodies.with(g.body("availables"), "data.caller", "NETWORK-TRANSACTIONS-API", "data.org_id", "ORG-0150"), null));
    s.add(new Sample("FPS payment.received.credit of 12,500 GBP (prefix match + high value)", "instantpay-fps",
        Bodies.with(g.body("instantpay-fps"), "event_type", "payment.received.credit", "data.amount", 12500.0), null));
    s.add(new Sample("SEPA payment.failed of 900 EUR", "instantpay-sepa",
        Bodies.with(g.body("instantpay-sepa"), "event_type", "payment.failed", "data.amount", 900.0), null));
    s.add(new Sample("SEPA payment.sent of 16,000 EUR (high value for SEPA)", "instantpay-sepa",
        Bodies.with(g.body("instantpay-sepa"), "event_type", "payment.sent", "data.amount", 16000.0), null));
    s.add(new Sample("BACS payment.sent of 12,000 GBP (high value) ", "instantpay-bacs",
        Bodies.with(g.body("instantpay-bacs"), "event_type", "payment.sent", "data.amount", 12000.0), null));
    s.add(new Sample("Malformed, non-JSON message on PlatformAuthorizations (on-error DROP = SNS behaviour)", pa,
        null, "LEGACY|NOT-JSON|payload"));
    return s;
  }

  // =============================================================================================
  // load: 1,000 msg/s with exact verification
  // =============================================================================================

  private void load(FlowCatalog catalog) throws Exception {
    HarnessProperties.Load cfg = props.getLoad();
    int rate = cfg.getRate();
    long durationMs = cfg.getDuration().toMillis();
    int capacity = (int) Math.min(Integer.MAX_VALUE - 16, (long) rate * (durationMs / 1000 + 5) + 1000);
    String runId = "load-" + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));

    List<String> queues = new ArrayList<>(catalog.consumerQueues());
    Map<String, Integer> queueIndex = new LinkedHashMap<>();
    queues.forEach(q -> queueIndex.put(q, queueIndex.size()));
    byte[][] expectedBySeq = new byte[queues.size()][capacity];
    Map<String, long[]> perFlow = new LinkedHashMap<>(); // [input copies, expected matches, expected errors]
    catalog.flows().forEach(f -> perFlow.put(f.id(), new long[3]));
    Map<String, Long> perTopic = new LinkedHashMap<>();

    MiActuatorClient mi = new MiActuatorClient(props.getMiActuatorUrl());
    JCSMPSession consumerSession = sessions.connect("consumers");
    JCSMPSession publisherSession = sessions.connect("publisher");
    LoadTestReport report = new LoadTestReport(runId, props, sessions.describe(), catalog);
    try {
      provisionQueues(consumerSession, catalog);
      Map<String, MiActuatorClient.FlowCounters> miBefore = mi.snapshot();
      report.miReachable = !miBefore.isEmpty();
      if (!report.miReachable) {
        LOG.warn("Micro-integration actuator not reachable at {}: the report will not include MI-side counters",
            props.getMiActuatorUrl());
      }

      try (ConsumerFleet fleet = new ConsumerFleet(consumerSession, runId, capacity, queues, null);
          LoadPublisher publisher = new LoadPublisher(publisherSession, props.getMessageType())) {

        EventGenerator gen = new EventGenerator(props.getSeed(), props.getTrafficMix(), cfg.getInvalidJsonRatio());
        LOG.info("LOAD TEST {}: publishing {} msg/s for {}s to {} source topics ({} flows, {} consumer queues)",
            runId, rate, durationMs / 1000, EventGenerator.TOPICS.size(), catalog.flows().size(), queues.size());

        LoadPublisher.Pacer pacer = new LoadPublisher.Pacer(rate);
        long start = System.nanoTime();
        long end = start + durationMs * 1_000_000L;
        long nextProgress = start + 5_000_000_000L;
        int seq = 0;
        long expectedTotal = 0;
        while (System.nanoTime() < end && seq < capacity) {
          pacer.acquire();
          SourceEvent ev = gen.next();
          perTopic.merge(ev.topic(), 1L, Long::sum);
          for (Flow f : catalog.subscribedFlows(ev.topic())) {
            long[] c = perFlow.get(f.id());
            c[0]++;
            if (ev.body() == null) {
              c[2]++;
            } else if (f.filter().matches(ev.body(), Map.of())) {
              c[1]++;
              for (String q : f.def().getConsumerQueues()) {
                expectedBySeq[queueIndex.get(q)][seq]++;
                expectedTotal++;
              }
            }
          }
          if (ev.body() != null) {
            ev.body().put("_harness", Map.of("run", runId, "seq", seq, "sent_us", EpochMicros.now()));
          }
          publisher.publish(ev.topic(), ev.body(), ev.rawText(), seq);
          seq++;
          long now = System.nanoTime();
          if (now >= nextProgress) {
            double secs = (now - start) / 1e9;
            LOG.info(String.format("  t=%3.0fs  published=%,d (%.0f msg/s)  broker-acked=%,d  delivered-to-consumer-queues=%,d / expected %,d",
                secs, publisher.sent.sum(), publisher.sent.sum() / secs, publisher.acked.sum(), fleet.totalReceived(), expectedTotal));
            nextProgress += 5_000_000_000L;
          }
        }
        long publishNanos = System.nanoTime() - start;
        report.published = seq;
        report.publishSeconds = publishNanos / 1e9;
        LOG.info("publishing finished: {} messages in {}s, waiting for broker acks and for deliveries to drain...",
            seq, String.format("%.1f", report.publishSeconds));

        publisher.awaitAcks(30_000);
        report.acked = publisher.acked.sum();
        report.nacked = publisher.nacked.sum();
        report.meanPublishAckMillis = publisher.meanAckLatencyMillis();

        long drainStart = System.nanoTime();
        long drainDeadline = drainStart + cfg.getDrainTimeout().toMillis() * 1_000_000L;
        while (fleet.totalReceived() < expectedTotal && System.nanoTime() < drainDeadline) {
          LockSupport.parkNanos(200_000_000);
        }
        report.drainSeconds = (System.nanoTime() - drainStart) / 1e9;
        report.drained = fleet.totalReceived() >= expectedTotal;
        LockSupport.parkNanos(3_000_000_000L); // grace period to catch late duplicates / unexpected deliveries

        report.expectedTotal = expectedTotal;
        report.perFlow = perFlow;
        report.perTopic = perTopic;
        report.collectQueueResults(fleet, queues, expectedBySeq, seq, start);
        Map<String, MiActuatorClient.FlowCounters> miAfter = mi.snapshot();
        miAfter.forEach((id, after) -> report.miDelta.put(id, after.minus(miBefore.get(id))));
      }
    } finally {
      publisherSession.closeSession();
      consumerSession.closeSession();
    }
    String path = report.write();
    LOG.info("\n" + report.markdown() + "\nReport written to " + path);
    exitCode = report.passed() ? 0 : 2;
  }

  /** Small helpers to tweak generated bodies for the curated samples. */
  static final class Bodies {
    private Bodies() {}

    @SuppressWarnings("unchecked")
    static Map<String, Object> with(Map<String, Object> body, Object... pathValuePairs) {
      for (int i = 0; i < pathValuePairs.length; i += 2) {
        String[] parts = ((String) pathValuePairs[i]).split("\\.");
        Map<String, Object> node = body;
        for (int p = 0; p < parts.length - 1; p++) {
          Object child = node.get(parts[p]);
          Map<String, Object> next = child instanceof Map<?, ?> m ? new LinkedHashMap<>((Map<String, Object>) m) : new LinkedHashMap<>();
          node.put(parts[p], next);
          node = next;
        }
        node.put(parts[parts.length - 1], pathValuePairs[i + 1]);
      }
      return body;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> without(Map<String, Object> body, String path) {
      String[] parts = path.split("\\.");
      Map<String, Object> node = body;
      for (int p = 0; p < parts.length - 1; p++) {
        Object child = node.get(parts[p]);
        if (!(child instanceof Map<?, ?> m)) {
          return body;
        }
        Map<String, Object> copy = new LinkedHashMap<>((Map<String, Object>) m);
        node.put(parts[p], copy);
        node = copy;
      }
      node.remove(parts[parts.length - 1]);
      return body;
    }
  }

}
