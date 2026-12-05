package com.solace.demo.payloadfilter.mi.interceptor;

import com.solace.demo.payloadfilter.core.PayloadFilters;
import com.solace.demo.payloadfilter.core.config.FlowDefinition;
import com.solace.demo.payloadfilter.core.config.PayloadFilterConfig;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;

/**
 * Compiles every enabled flow's filter at start-up and indexes the flows by output-binding name,
 * which is the key the MDK gives us when it asks for a producer interceptor.
 *
 * <p>An invalid filter (bad SpEL, unknown operator, malformed SNS policy) throws here, so the
 * micro-integration fails to start with a clear error message and never processes traffic with a
 * broken flow.
 *
 * <p>It also logs a one-line statistics summary per flow at a fixed interval
 * ({@code payload-filter.runtime.stats-log-interval}, default 30s, 0 to disable), which is handy
 * while the load test runs.
 */
public final class PayloadFilterRegistry implements DisposableBean {

  private static final Logger LOG = LoggerFactory.getLogger(PayloadFilterRegistry.class);

  private final Map<String, FlowRuntime> byOutputBinding;
  private final ScheduledExecutorService statsLogger;

  public PayloadFilterRegistry(PayloadFilterConfig config, Duration statsLogInterval) {
    config.validate();
    Map<String, FlowRuntime> map = new LinkedHashMap<>();
    List<FlowDefinition> flows = config.getFlows();
    for (int i = 0; i < flows.size(); i++) {
      FlowDefinition f = flows.get(i);
      if (f.isEnabled()) {
        FlowRuntime rt = new FlowRuntime(i, f, config.getDefaults());
        map.put(rt.outputBinding(), rt);
      }
    }
    this.byOutputBinding = Collections.unmodifiableMap(map);
    logFlowTable();

    if (statsLogInterval != null && !statsLogInterval.isZero() && !map.isEmpty()) {
      statsLogger = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "payload-filter-stats");
        t.setDaemon(true);
        return t;
      });
      long ms = statsLogInterval.toMillis();
      statsLogger.scheduleAtFixedRate(new StatsLogger(), ms, ms, TimeUnit.MILLISECONDS);
    } else {
      statsLogger = null;
    }
  }

  /** The flow published through {@code outputBinding}, or null if it is not a payload-filter binding. */
  public FlowRuntime forOutputBinding(String outputBinding) {
    return byOutputBinding.get(outputBinding);
  }

  public Collection<FlowRuntime> flows() {
    return byOutputBinding.values();
  }

  private void logFlowTable() {
    StringBuilder sb = new StringBuilder();
    sb.append("\n================================================================================================\n");
    sb.append(" Payload Filter Micro-Integration: ").append(byOutputBinding.size()).append(" business flow(s)\n");
    sb.append("================================================================================================\n");
    for (FlowRuntime rt : byOutputBinding.values()) {
      FlowDefinition f = rt.flow();
      sb.append(String.format(" [workflow %d] %s   (owner: %s)%n", rt.index(), f.getId(),
          f.getOwner() == null ? "-" : f.getOwner()));
      if (f.getDescription() != null) {
        sb.append("     ").append(f.getDescription().strip()).append('\n');
      }
      sb.append("     source topics : ").append(f.getSourceTopics()).append('\n');
      sb.append("     input queue   : ").append(rt.inputQueue()).append("   (binding ").append(rt.inputBinding()).append(")\n");
      sb.append("     output topic  : ").append(f.getOutputTopic()).append("   (binding ").append(rt.outputBinding()).append(")\n");
      sb.append("     filter (").append(PayloadFilters.filterType(f)).append(") -> SpEL:\n");
      for (String line : rt.filter().getExpressionString().split("\n")) {
        sb.append("        ").append(line.strip()).append('\n');
      }
      sb.append("     on-error      : ").append(rt.onError()).append('\n');
    }
    sb.append("================================================================================================");
    LOG.info(sb.toString());
  }

  @Override
  public void destroy() {
    if (statsLogger != null) {
      statsLogger.shutdownNow();
    }
  }

  /** Logs per-flow counters and the rate since the previous log line. */
  private final class StatsLogger implements Runnable {
    private final Map<String, Long> previous = new LinkedHashMap<>();
    private long previousNanos = System.nanoTime();

    @Override
    public void run() {
      long now = System.nanoTime();
      double seconds = (now - previousNanos) / 1e9;
      previousNanos = now;
      long totalIn = 0;
      StringBuilder sb = new StringBuilder("payload-filter stats:");
      for (FlowRuntime rt : byOutputBinding.values()) {
        long evaluated = rt.evaluated();
        long delta = evaluated - previous.getOrDefault(rt.id(), 0L);
        previous.put(rt.id(), evaluated);
        totalIn += delta;
        if (evaluated == 0) {
          continue;
        }
        sb.append(String.format("%n  %-55s in=%,d (%.0f/s) matched=%,d filtered=%,d errors=%,d eval=%.1fus",
            rt.id(), evaluated, delta / seconds, rt.matched(), rt.filteredOut(), rt.errors(), rt.meanEvaluationMicros()));
      }
      if (totalIn > 0) {
        sb.append(String.format("%n  TOTAL input rate across flows: %.0f msg/s", totalIn / seconds));
        LOG.info(sb.toString());
      }
    }
  }
}
