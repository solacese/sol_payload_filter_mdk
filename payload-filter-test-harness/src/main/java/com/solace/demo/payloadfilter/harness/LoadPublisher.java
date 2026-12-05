package com.solace.demo.payloadfilter.harness;

import com.solace.demo.payloadfilter.core.json.JsonPayloads;
import com.solacesystems.jcsmp.BytesMessage;
import com.solacesystems.jcsmp.DeliveryMode;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.JCSMPStreamingPublishCorrelatingEventHandler;
import com.solacesystems.jcsmp.TextMessage;
import com.solacesystems.jcsmp.Topic;
import com.solacesystems.jcsmp.XMLMessage;
import com.solacesystems.jcsmp.XMLMessageProducer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The "publisher applications": publishes persistent (guaranteed) messages to the source topics at
 * a fixed rate.
 *
 * <p><b>Pacing.</b> Timers on Windows and in containers are coarse (often 1 to 15 ms), so the
 * publisher does not sleep between messages. It computes how many messages should have been sent
 * by now ({@code rate × elapsed}) and sends the deficit, then parks briefly. The average rate is
 * therefore exact, whatever the timer resolution.
 *
 * <p><b>Acknowledgments.</b> Publishing is asynchronous (streaming, up to 255 messages in flight).
 * Broker ACKs/NACKs arrive on the JCSMP callback thread and are counted; publish-ACK latency is
 * also tracked.
 */
public final class LoadPublisher implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(LoadPublisher.class);

  private final XMLMessageProducer producer;
  private final boolean textMessages;
  private final Map<String, Topic> topics = new ConcurrentHashMap<>();
  private final Map<Long, Long> inflightSentNanos = new ConcurrentHashMap<>();

  final LongAdder sent = new LongAdder();
  final LongAdder acked = new LongAdder();
  final LongAdder nacked = new LongAdder();
  final LongAdder ackLatencyMicrosTotal = new LongAdder();

  public LoadPublisher(JCSMPSession session, String messageType) throws JCSMPException {
    this.textMessages = !"BYTES".equalsIgnoreCase(messageType);
    this.producer = session.getMessageProducer(new JCSMPStreamingPublishCorrelatingEventHandler() {
      @Override
      public void responseReceivedEx(Object key) {
        acked.increment();
        Long t = key == null ? null : inflightSentNanos.remove((Long) key);
        if (t != null) {
          ackLatencyMicrosTotal.add((System.nanoTime() - t) / 1_000);
        }
      }

      @Override
      public void handleErrorEx(Object key, JCSMPException cause, long timestamp) {
        nacked.increment();
        if (key != null) {
          inflightSentNanos.remove((Long) key);
        }
        LOG.warn("publish NACK for message {}: {}", key, cause.toString());
      }
    });
  }

  /** Publishes one message (JSON body, or a raw non-JSON string) to {@code topic}. */
  public void publish(String topic, Map<String, Object> body, String rawText, long correlation) throws JCSMPException {
    XMLMessage msg;
    String content = body != null ? JsonPayloads.toJson(body) : rawText;
    if (textMessages) {
      TextMessage t = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
      t.setText(content);
      msg = t;
    } else {
      BytesMessage b = JCSMPFactory.onlyInstance().createMessage(BytesMessage.class);
      b.setData(content.getBytes(StandardCharsets.UTF_8));
      msg = b;
    }
    msg.setDeliveryMode(DeliveryMode.PERSISTENT);
    msg.setHTTPContentType(body != null ? "application/json" : "text/plain");
    msg.setCorrelationKey(correlation);
    inflightSentNanos.put(correlation, System.nanoTime());
    producer.send(msg, topics.computeIfAbsent(topic, JCSMPFactory.onlyInstance()::createTopic));
    sent.increment();
  }

  /** Paces a publishing loop: blocks until the next message is due at {@code ratePerSecond}. */
  public static final class Pacer {
    private final double ratePerNano;
    private final long startNanos = System.nanoTime();
    private long issued;

    public Pacer(int ratePerSecond) {
      this.ratePerNano = ratePerSecond / 1e9;
    }

    /** Waits (if needed) until at least one more message may be sent. */
    public void acquire() {
      while (true) {
        long due = (long) ((System.nanoTime() - startNanos) * ratePerNano);
        if (issued < due) {
          issued++;
          return;
        }
        LockSupport.parkNanos(200_000); // 0.2 ms
      }
    }
  }

  /** Waits until every sent message has been ACKed or NACKed, or the timeout elapses. */
  public boolean awaitAcks(long timeoutMillis) {
    long deadline = System.currentTimeMillis() + timeoutMillis;
    while (acked.sum() + nacked.sum() < sent.sum() && System.currentTimeMillis() < deadline) {
      LockSupport.parkNanos(10_000_000);
    }
    return acked.sum() + nacked.sum() >= sent.sum();
  }

  public double meanAckLatencyMillis() {
    long n = acked.sum();
    return n == 0 ? 0 : ackLatencyMicrosTotal.sum() / 1_000.0 / n;
  }

  @Override
  public void close() {
    producer.close();
  }
}
