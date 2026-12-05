package com.solace.demo.payloadfilter.mi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.solace.demo.payloadfilter.core.config.PayloadFilterConfig;
import com.solace.demo.payloadfilter.mi.bootstrap.FlowBindingsEnvironmentPostProcessor;
import com.solace.demo.payloadfilter.mi.interceptor.PayloadFilterRegistry;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.FileSystemResource;

/**
 * Broker-less tests of the micro-integration's own logic:
 *
 * <ul>
 *   <li>the shipped {@code config/payload-filter-flows.yml} is valid and every filter compiles;
 *   <li>the flow → MDK workflow/binding expansion produces the expected properties;
 *   <li>invalid filters stop the application from starting.
 * </ul>
 *
 * The interceptor's drop/ACK mechanics are covered in {@code PayloadFilterProducerInterceptorTest}.
 */
class PayloadFilterMicroIntegrationTest {

  static PayloadFilterConfig loadShippedFlows() throws Exception {
    Path file = Path.of("..", "config", "payload-filter-flows.yml");
    assertThat(Files.exists(file)).as("config/payload-filter-flows.yml exists").isTrue();
    StandardEnvironment env = new StandardEnvironment();
    for (PropertySource<?> ps : new YamlPropertySourceLoader().load("flows", new FileSystemResource(file))) {
      env.getPropertySources().addLast(ps);
    }
    return new Binder(ConfigurationPropertySources.get(env))
        .bind(PayloadFilterConfig.PREFIX, PayloadFilterConfig.class)
        .orElseThrow(() -> new IllegalStateException("no payload-filter config"));
  }

  @Test
  void shippedFlowFileIsValidAndEveryFilterCompiles() throws Exception {
    PayloadFilterConfig config = loadShippedFlows();
    assertThat(config.enabledFlows()).hasSizeGreaterThanOrEqualTo(10);
    PayloadFilterRegistry registry = new PayloadFilterRegistry(config, Duration.ZERO);
    assertThat(registry.flows()).hasSize(config.enabledFlows().size());
    // The SNS earmark policy from the brief compiles to the expected SpEL.
    assertThat(registry.forOutputBinding("output-0").filter().getExpressionString())
        .contains("exists('data.metadata.corporate_metadata.earmark_id')");
  }

  @Test
  void flowsExpandIntoMdkWorkflowsAndSolaceBindings() throws Exception {
    PayloadFilterConfig config = loadShippedFlows();
    Map<String, Object> p = FlowBindingsEnvironmentPostProcessor.generate(config);

    // workflow 3 = banking-account-operations-purge
    assertThat(p).containsEntry("solace.connector.workflows.3.enabled", "true")
        .containsEntry("solace.connector.workflows.3.name", "banking-account-operations-purge")
        .containsEntry("solace.connector.workflows.3.input-bindings[0]", "input-3")
        .containsEntry("solace.connector.workflows.3.output-bindings[0]", "output-3")
        .containsEntry("solace.connector.workflows.3.transform.enabled", "true")
        .containsEntry("solace.connector.workflows.3.acknowledgment.publish-async", "true")
        .containsEntry("spring.cloud.stream.bindings.input-3.destination", "pf.in.banking-account-operations-purge")
        .containsEntry("spring.cloud.stream.solace.bindings.input-3.consumer.provision-durable-queue", "true")
        .containsEntry("spring.cloud.stream.solace.bindings.input-3.consumer.queue-additional-subscriptions",
            "psm/accounts/status-changes/>")
        .containsEntry("spring.cloud.stream.bindings.output-3.destination",
            "psm/filtered/psm-banking/account-operations-purge/v1");

    // multi-topic flow
    int hv = indexOf(config, "instantpay-high-value-payments");
    assertThat(p.get("spring.cloud.stream.solace.bindings.input-" + hv + ".consumer.queue-additional-subscriptions"))
        .isEqualTo("psm/instantpay/fps/>,psm/instantpay/bacs/>,psm/instantpay/sepa/>");
  }

  @Test
  void disabledFlowKeepsItsIndexButCreatesNoBindings() throws Exception {
    PayloadFilterConfig config = loadShippedFlows();
    config.getFlows().get(1).setEnabled(false);
    Map<String, Object> p = FlowBindingsEnvironmentPostProcessor.generate(config);
    assertThat(p).containsEntry("solace.connector.workflows.1.enabled", "false")
        .doesNotContainKey("spring.cloud.stream.bindings.input-1.destination")
        .containsEntry("spring.cloud.stream.bindings.input-2.destination",
            "pf.in.banking-interest-bearing-account-authorization-registration");
  }

  @Test
  void invalidFilterPreventsStartUp() throws Exception {
    PayloadFilterConfig config = loadShippedFlows();
    config.getFlows().get(0).getFilter().setSnsPolicy("{\"data\": {\"amount\": [{\"between\": [1, 2]}]}}");
    assertThatThrownBy(() -> new PayloadFilterRegistry(config, Duration.ZERO))
        .hasMessageContaining("cashmgt-earmark-cash-out")
        .hasMessageContaining("unsupported SNS operator");
  }

  @Test
  void bothFilterStylesOnOneFlowIsRejected() throws Exception {
    PayloadFilterConfig config = loadShippedFlows();
    config.getFlows().get(0).getFilter().setSpel("exists('x')");
    assertThatThrownBy(config::validate).hasMessageContaining("exactly one of 'filter.spel' or 'filter.sns-policy'");
  }

  private static int indexOf(PayloadFilterConfig config, String id) {
    List<String> ids = config.getFlows().stream().map(f -> f.getId()).toList();
    return ids.indexOf(id);
  }
}
