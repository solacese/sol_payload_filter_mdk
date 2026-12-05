package com.solace.demo.payloadfilter.mi.interceptor;

import com.solace.connector.core.customizer.ProducerBindingMessageInterceptor;
import com.solace.connector.core.io.header.ConnectorBinderHeaders;
import com.solace.connector.core.io.outbound.PublishAcknowledgmentCallback;
import com.solace.demo.payloadfilter.core.config.OnErrorAction;
import com.solace.spring.cloud.stream.binder.messaging.SolaceBinderHeaders;
import com.solace.spring.cloud.stream.binder.util.CorrelationData;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.MessagingException;
import org.springframework.messaging.support.MessageBuilder;

/**
 * <b>The filter.</b> An MDK {@link ProducerBindingMessageInterceptor} that runs inside the
 * workflow pipeline, just before a message is handed to the flow's output (Solace producer)
 * binding.
 *
 * <pre>
 *   input-N (queue) ─▶ MDK workflow ─▶ [transforms: pass-through] ─▶ THIS INTERCEPTOR ─▶ output-N (topic)
 *                                                                       │
 *                                    filter says "no match" ────────────┘─▶ message is NOT published,
 *                                                                           input message is ACKed
 * </pre>
 *
 * <h2>How a message is dropped safely (no loss, no redelivery loop)</h2>
 *
 * The MDK framework has no "filter" stage. It always sends the (transformed) message to the output
 * channel and ACKs the input message once the publish is confirmed. We use two documented
 * framework behaviours:
 *
 * <ol>
 *   <li>A channel interceptor that returns {@code null} from {@code before()} stops the send:
 *       Spring Integration's {@code AbstractMessageChannel.send()} returns {@code false} and the
 *       producer binding never sees the message. The MDK output senders ignore that return value.
 *   <li>Before calling the output channel, the MDK attaches the publish-acknowledgment handle to the
 *       message: {@code solace_scst_confirmCorrelation} ({@link CorrelationData}) for Solace
 *       producers, or the generic {@link ConnectorBinderHeaders#PUBLISH_ACKNOWLEDGMENT_CALLBACK}.
 *       Completing that handle as successful tells the framework the message is "done". In async
 *       mode it then ACKs the input message; in sync mode it stops waiting.
 * </ol>
 *
 * So a non-matching message is consumed and ACKed from the flow's input queue but never published,
 * which matches SNS skipping the delivery to a subscription whose policy does not match.
 *
 * <h2>Errors</h2>
 *
 * Invalid JSON or an expression that throws is handled per the flow's {@code on-error}:
 * {@code DROP} (default; SNS-compatible "no match"), {@code PASS} (publish anyway) or {@code FAIL}
 * (throw, so the framework NACKs and the broker redelivers, eventually to the queue's DMQ).
 */
final class PayloadFilterProducerInterceptor implements ProducerBindingMessageInterceptor {

  /** Solace user property added to republished messages to identify the business flow. */
  static final String FLOW_HEADER = "pf_flow_id";

  private static final Logger LOG = LoggerFactory.getLogger(PayloadFilterProducerInterceptor.class);
  /** Per-message decisions; enable with logging.level.payload-filter.decisions=DEBUG. */
  private static final Logger DECISIONS = LoggerFactory.getLogger("payload-filter.decisions");

  private final FlowRuntime flow;

  PayloadFilterProducerInterceptor(FlowRuntime flow) {
    this.flow = flow;
  }

  @Override
  public @Nullable Message<?> before(Message<?> message) {
    Object payload = message.getPayload();
    if (flow.payloadTypeLogged.compareAndSet(false, true)) {
      LOG.info("flow '{}': first message received, payload type = {}", flow.id(), payload.getClass().getSimpleName());
    }

    long start = System.nanoTime();
    boolean matches;
    try {
      matches = flow.filter().matchesPayload(payload, message.getHeaders());
    } catch (RuntimeException e) {
      flow.evaluationNanos.add(System.nanoTime() - start);
      flow.errors.increment();
      return onError(message, e);
    }
    flow.evaluationNanos.add(System.nanoTime() - start);

    if (matches) {
      flow.matched.increment();
      DECISIONS.debug("flow '{}': MATCH -> publish to output binding {}", flow.id(), flow.outputBinding());
      return flow.addFlowHeader()
          ? MessageBuilder.fromMessage(message).setHeader(FLOW_HEADER, flow.id()).build()
          : message;
    }
    flow.filteredOut.increment();
    DECISIONS.debug("flow '{}': NO MATCH -> acknowledged and not published", flow.id());
    completeAsFiltered(message.getHeaders());
    return null; // stop the send: nothing reaches the Solace producer binding
  }

  private @Nullable Message<?> onError(Message<?> message, RuntimeException e) {
    OnErrorAction action = flow.onError();
    long n = flow.errors();
    if (n <= 10 || n % 1000 == 0) { // rate-limited: a flood of bad messages must not flood the log
      LOG.warn("flow '{}': message could not be evaluated ({}), on-error={} [error #{} for this flow]",
          flow.id(), e.getMessage(), action, n);
    }
    return switch (action) {
      case PASS -> message;
      case FAIL -> throw new MessagingException(message, "payload filter of flow '" + flow.id() + "' failed", e);
      case DROP -> {
        completeAsFiltered(message.getHeaders());
        yield null;
      }
    };
  }

  /**
   * Resolves the MDK publish acknowledgment as "success" for a message we chose not to publish, so the
   * framework ACKs the input message and does not wait for a broker confirmation that will never come.
   */
  static void completeAsFiltered(MessageHeaders headers) {
    if (headers.get(SolaceBinderHeaders.CONFIRM_CORRELATION) instanceof CorrelationData correlation) {
      correlation.getFuture().complete(null);
    }
    if (headers.get(ConnectorBinderHeaders.PUBLISH_ACKNOWLEDGMENT_CALLBACK) instanceof PublishAcknowledgmentCallback cb) {
      cb.onPublishSuccess();
    }
  }

  @Override
  public String toString() {
    return "PayloadFilterProducerInterceptor[" + flow.id() + "]";
  }
}
