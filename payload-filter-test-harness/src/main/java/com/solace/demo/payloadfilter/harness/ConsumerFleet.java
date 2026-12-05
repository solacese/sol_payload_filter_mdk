package com.solace.demo.payloadfilter.harness;

import com.solace.demo.payloadfilter.core.json.JsonPayloads;
import com.solacesystems.jcsmp.BytesMessage;
import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.ConsumerFlowProperties;
import com.solacesystems.jcsmp.FlowReceiver;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.SDTMap;
import com.solacesystems.jcsmp.TextMessage;
import com.solacesystems.jcsmp.XMLMessageListener;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The "consumer applications": one JCSMP flow (client-ACK) per SQS-equivalent consumer queue.
 *
 * <p>For every received message the harness reads the {@code _harness} block that the publisher put
 * in the JSON body ({@code run}, {@code seq}, {@code sent_us}) and records:
 *
 * <ul>
 *   <li>a per-queue receive count for each sequence number, so missing, unexpected and duplicated
 *       deliveries can be found exactly;
 *   <li>the end-to-end latency (publisher send → consumer receive, same host clock);
 *   <li>whether the MI's {@code pf_flow_id} user property is present.
 * </ul>
 *
 * Messages left on the queues by earlier runs (different {@code run}) are ACKed and counted as stale.
 */
public final class ConsumerFleet implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(ConsumerFleet.class);

  /** Per-queue receive state. */
  public static final class QueueStats {
    final String queue;
    final AtomicIntegerArray countsBySeq;
    final LongAdder received = new LongAdder();
    final LongAdder stale = new LongAdder();
    final LongAdder unparseable = new LongAdder();
    final LongAdder withFlowHeader = new LongAdder();
    final AtomicLong firstReceiveNanos = new AtomicLong();
    final AtomicLong lastReceiveNanos = new AtomicLong();
    private long[] latenciesMicros = new long[4096];
    private int latencyCount;

    QueueStats(String queue, int capacity) {
      this.queue = queue;
      this.countsBySeq = new AtomicIntegerArray(capacity);
    }

    synchronized void recordLatency(long micros) {
      if (latencyCount == latenciesMicros.length) {
        latenciesMicros = Arrays.copyOf(latenciesMicros, latenciesMicros.length * 2);
      }
      latenciesMicros[latencyCount++] = micros;
    }

    synchronized long[] sortedLatencies() {
      long[] copy = Arrays.copyOf(latenciesMicros, latencyCount);
      Arrays.sort(copy);
      return copy;
    }

    public String queue() {
      return queue;
    }

    public long received() {
      return received.sum();
    }

    public long stale() {
      return stale.sum();
    }

    public long withFlowHeader() {
      return withFlowHeader.sum();
    }

    public int countFor(int seq) {
      return seq < countsBySeq.length() ? countsBySeq.get(seq) : 0;
    }
  }

  private final JCSMPSession session;
  private final String runId;
  private final Map<String, QueueStats> stats = new LinkedHashMap<>();
  private final List<FlowReceiver> receivers = new ArrayList<>();
  /** Optional per-message callback (samples mode prints each delivery). */
  private final Delivery onDelivery;

  /** Callback invoked for each delivery that belongs to the current run. */
  @FunctionalInterface
  public interface Delivery {
    void delivered(String queue, int seq, String flowHeader, Map<String, Object> body);
  }

  public ConsumerFleet(JCSMPSession session, String runId, int seqCapacity, Iterable<String> queues, Delivery onDelivery)
      throws JCSMPException {
    this.session = session;
    this.runId = runId;
    this.onDelivery = onDelivery;
    for (String q : queues) {
      QueueStats s = new QueueStats(q, seqCapacity);
      stats.put(q, s);
      ConsumerFlowProperties fp = new ConsumerFlowProperties();
      fp.setEndpoint(JCSMPFactory.onlyInstance().createQueue(q));
      fp.setAckMode(JCSMPProperties.SUPPORTED_MESSAGE_ACK_CLIENT);
      fp.setStartState(true);
      FlowReceiver r = session.createFlow(new Listener(s), fp);
      receivers.add(r);
    }
    LOG.info("consuming from {} consumer queue(s)", stats.size());
  }

  public Map<String, QueueStats> stats() {
    return stats;
  }

  public long totalReceived() {
    return stats.values().stream().mapToLong(QueueStats::received).sum();
  }

  @Override
  public void close() {
    receivers.forEach(FlowReceiver::close);
  }

  private final class Listener implements XMLMessageListener {
    private final QueueStats s;

    Listener(QueueStats s) {
      this.s = s;
    }

    @Override
    @SuppressWarnings("unchecked")
    public void onReceive(BytesXMLMessage msg) {
      long nowNanos = System.nanoTime();
      long nowMicros = EpochMicros.now();
      try {
        Map<String, Object> body;
        try {
          body = JsonPayloads.toJsonObject(payloadOf(msg));
        } catch (RuntimeException e) {
          s.unparseable.increment();
          return;
        }
        Object h = body.get("_harness");
        if (!(h instanceof Map<?, ?> meta) || !runId.equals(((Map<String, Object>) meta).get("run"))) {
          s.stale.increment();
          return;
        }
        int seq = ((Number) meta.get("seq")).intValue();
        long sentMicros = ((Number) meta.get("sent_us")).longValue();
        if (seq < s.countsBySeq.length()) {
          s.countsBySeq.incrementAndGet(seq);
        }
        s.received.increment();
        s.firstReceiveNanos.compareAndSet(0, nowNanos);
        s.lastReceiveNanos.set(nowNanos);
        s.recordLatency(Math.max(0, nowMicros - sentMicros));
        String flowHeader = null;
        SDTMap props = msg.getProperties();
        if (props != null && props.containsKey("pf_flow_id")) {
          flowHeader = props.getString("pf_flow_id");
          s.withFlowHeader.increment();
        }
        if (onDelivery != null) {
          onDelivery.delivered(s.queue, seq, flowHeader, body);
        }
      } catch (Exception e) {
        LOG.warn("error processing message on {}: {}", s.queue, e.toString());
      } finally {
        msg.ackMessage();
      }
    }

    @Override
    public void onException(JCSMPException e) {
      LOG.warn("consumer flow on {} failed: {}", s.queue, e.toString());
    }
  }

  /** Extracts the body of a Text, Bytes or attachment-carrying message. */
  static Object payloadOf(BytesXMLMessage msg) {
    if (msg instanceof TextMessage t) {
      return t.getText();
    }
    if (msg instanceof BytesMessage b && b.getData() != null) {
      return b.getData();
    }
    int len = msg.getAttachmentContentLength();
    if (len > 0) {
      byte[] bytes = new byte[len];
      msg.readAttachmentBytes(bytes);
      return bytes;
    }
    byte[] content = msg.getBytes();
    return content == null ? "" : new String(content, StandardCharsets.UTF_8);
  }
}
