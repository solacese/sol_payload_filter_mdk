package com.solace.demo.payloadfilter.mi.interceptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.solace.connector.core.io.header.ConnectorBinderHeaders;
import com.solace.connector.core.io.outbound.PublishAcknowledgmentCallback;
import com.solace.demo.payloadfilter.core.config.FlowDefaults;
import com.solace.demo.payloadfilter.core.config.FlowDefinition;
import com.solace.demo.payloadfilter.core.config.OnErrorAction;
import com.solace.spring.cloud.stream.binder.messaging.SolaceBinderHeaders;
import com.solace.spring.cloud.stream.binder.util.CorrelationData;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessagingException;
import org.springframework.messaging.support.MessageBuilder;

/**
 * Verifies the drop mechanics that make filtering safe inside the MDK pipeline:
 * a non-matching message returns {@code null} (nothing is published) and its publish
 * acknowledgment is completed as success (so the MDK ACKs the input message).
 */
class PayloadFilterProducerInterceptorTest {

  static FlowRuntime flow(String spel, OnErrorAction onError) {
    FlowDefinition f = new FlowDefinition();
    f.setId("test-flow");
    f.setSourceTopics(List.of("a/>"));
    f.setOutputTopic("out/topic");
    f.getFilter().setSpel(spel);
    f.setOnError(onError);
    return new FlowRuntime(0, f, new FlowDefaults());
  }

  static Message<byte[]> msg(String json, CorrelationData correlation) {
    return MessageBuilder.withPayload(json.getBytes(StandardCharsets.UTF_8))
        .setHeader(SolaceBinderHeaders.CONFIRM_CORRELATION, correlation)
        .build();
  }

  @Test
  void matchingMessageIsPublishedWithFlowHeaderAndAckIsLeftToTheBroker() {
    FlowRuntime rt = flow("anyOf('data.status', 'PURGE')", OnErrorAction.DROP);
    CorrelationData correlation = new CorrelationData();
    Message<?> out = new PayloadFilterProducerInterceptor(rt).before(msg("{\"data\":{\"status\":\"PURGE\"}}", correlation));

    assertThat(out).isNotNull();
    assertThat(out.getHeaders().get(PayloadFilterProducerInterceptor.FLOW_HEADER)).isEqualTo("test-flow");
    assertThat(correlation.getFuture()).as("broker will confirm the real publish").isNotDone();
    assertThat(rt.matched()).isEqualTo(1);
  }

  @Test
  void nonMatchingMessageIsDroppedAndItsPublishAckCompletedAsSuccess() {
    FlowRuntime rt = flow("anyOf('data.status', 'PURGE')", OnErrorAction.DROP);
    CorrelationData correlation = new CorrelationData();
    Message<?> out = new PayloadFilterProducerInterceptor(rt).before(msg("{\"data\":{\"status\":\"ACTIVE\"}}", correlation));

    assertThat(out).as("send is stopped").isNull();
    assertThat(correlation.getFuture()).as("MDK will ACK the input message").isCompleted();
    assertThat(correlation.getFuture()).isNotCompletedExceptionally();
    assertThat(rt.filteredOut()).isEqualTo(1);
  }

  @Test
  void genericMdkPublishCallbackIsAlsoResolved() {
    AtomicBoolean success = new AtomicBoolean();
    PublishAcknowledgmentCallback cb = new PublishAcknowledgmentCallback() {
      @Override
      public void onPublishSuccess() {
        success.set(true);
      }

      @Override
      public void onPublishFailure(Throwable cause) {}
    };
    Message<byte[]> m = MessageBuilder.withPayload("{}".getBytes(StandardCharsets.UTF_8))
        .setHeader(ConnectorBinderHeaders.PUBLISH_ACKNOWLEDGMENT_CALLBACK, cb).build();
    assertThat(new PayloadFilterProducerInterceptor(flow("exists('x')", OnErrorAction.DROP)).before(m)).isNull();
    assertThat(success).isTrue();
  }

  @Test
  void invalidJsonFollowsOnErrorPolicy() {
    CorrelationData c1 = new CorrelationData();
    FlowRuntime drop = flow("exists('x')", OnErrorAction.DROP);
    assertThat(new PayloadFilterProducerInterceptor(drop).before(msg("not json", c1))).isNull();
    assertThat(c1.getFuture()).isCompleted();
    assertThat(drop.errors()).isEqualTo(1);

    CorrelationData c2 = new CorrelationData();
    assertThat(new PayloadFilterProducerInterceptor(flow("exists('x')", OnErrorAction.PASS)).before(msg("not json", c2)))
        .isNotNull();
    assertThat(c2.getFuture()).isNotDone();

    CorrelationData c3 = new CorrelationData();
    PayloadFilterProducerInterceptor fail = new PayloadFilterProducerInterceptor(flow("exists('x')", OnErrorAction.FAIL));
    assertThatThrownBy(() -> fail.before(msg("not json", c3))).isInstanceOf(MessagingException.class);
    assertThat(c3.getFuture()).isNotDone();
  }
}
