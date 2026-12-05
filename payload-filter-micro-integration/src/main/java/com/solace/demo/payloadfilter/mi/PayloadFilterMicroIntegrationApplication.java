package com.solace.demo.payloadfilter.mi;

import com.solace.demo.payloadfilter.core.config.PayloadFilterConfig;
import com.solace.demo.payloadfilter.mi.endpoint.PayloadFiltersEndpoint;
import com.solace.demo.payloadfilter.mi.interceptor.FlowRuntime;
import com.solace.demo.payloadfilter.mi.interceptor.PayloadFilterProducerInterceptorFactory;
import com.solace.demo.payloadfilter.mi.interceptor.PayloadFilterRegistry;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * <h1>Payload Filter Micro-Integration</h1>
 *
 * A Solace Micro-Integration (built with the Solace MDK) that reproduces Amazon SNS → SQS
 * <em>payload-based message filtering</em> on Solace.
 *
 * <h2>The problem</h2>
 *
 * On AWS, each consuming team subscribes its SQS queues to the producers' SNS topics and attaches
 * a filter policy that looks inside the JSON body (for example {@code data.category},
 * {@code data.metadata.corporate_metadata.earmark_id}). Solace topic subscriptions filter on the
 * topic name, but here the publishers do not know what consumers filter on and do not put those
 * fields in the topic or in headers. The filtering therefore has to look at the payload.
 *
 * <h2>The solution</h2>
 *
 * <pre>
 *   Publisher (unchanged)                    Payload Filter MI (this app)                     Consumers
 *   ─────────────────────                    ────────────────────────────                     ─────────
 *   psm/payments/platform-authorizations/v1 ─┬─▶ pf.in.cashmgt-earmark  ─▶ [SpEL] ─▶ psm/filtered/psm-cashmgt/... ─▶ queue psm-cashmgt.earmark
 *                                            ├─▶ pf.in.banking-ibaar    ─▶ [SpEL] ─▶ psm/filtered/psm-banking/... ─▶ queue psm-banking.ibaar
 *                                            └─▶ pf.in.corporate-orgs   ─▶ [SpEL] ─▶ psm/filtered/psm-corporate/..─▶ queue psm-corporate.orgs
 * </pre>
 *
 * <ul>
 *   <li>Each <b>business flow</b> (one SNS subscription) is one MDK workflow. It is declared in
 *       {@code config/payload-filter-flows.yml} and expanded into bindings by
 *       {@code FlowBindingsEnvironmentPostProcessor}.
 *   <li>The broker fans each source event out to every flow's input queue, so the flows are
 *       independent and isolated from each other, as SNS subscriptions are.
 *   <li>The flow's SpEL filter is applied by {@code PayloadFilterProducerInterceptor}: matching
 *       messages are republished, others are ACKed and dropped.
 *   <li>Any number of consumer queues (the SQS equivalents) subscribe to a flow's output topic.
 * </ul>
 *
 * Adding or changing a filter is a configuration change plus a restart of this micro-integration.
 * Publishers and consumers are not touched.
 */
@SpringBootApplication
public class PayloadFilterMicroIntegrationApplication {

  public static void main(String[] args) {
    SpringApplication.run(PayloadFilterMicroIntegrationApplication.class, args);
  }

  /** Binds {@code payload-filter.*} (normally from config/payload-filter-flows.yml). */
  @Bean
  @ConfigurationProperties(PayloadFilterConfig.PREFIX)
  public PayloadFilterConfig payloadFilterConfig() {
    return new PayloadFilterConfig();
  }

  /** Compiles every flow's filter at start-up (fails fast on invalid filters). */
  @Bean
  public PayloadFilterRegistry payloadFilterRegistry(PayloadFilterConfig config,
      @Value("${payload-filter.runtime.stats-log-interval:30s}") Duration statsLogInterval) {
    return new PayloadFilterRegistry(config, statsLogInterval);
  }

  /** MDK extension point: attaches the filter to each flow's output binding. */
  @Bean
  public PayloadFilterProducerInterceptorFactory payloadFilterProducerInterceptorFactory(PayloadFilterRegistry registry) {
    return new PayloadFilterProducerInterceptorFactory(registry);
  }

  // NOTE on "Always-Enabled Message Transforms" (MDK development guide):
  // the guide asks every new micro-integration to register a
  // RequiresTransformEnabledConfigurationValidation bean. Since framework 4.3.x the framework's
  // ConfigurationValidationAutoConfiguration registers it itself (bean "requiresTransformEnabledValidation"),
  // so we only need solace.connector.default.workflow.transform.enabled=true (internal application.yml),
  // plus transform.enabled=true on every generated workflow.

  /** {@code /actuator/payloadfilters}. */
  @Bean
  public PayloadFiltersEndpoint payloadFiltersEndpoint(PayloadFilterRegistry registry) {
    return new PayloadFiltersEndpoint(registry);
  }

  /**
   * Micrometer meters (visible on {@code /actuator/metrics/payload.filter.messages}):
   * {@code payload.filter.messages{flow=<id>, result=matched|filtered_out|error}}.
   */
  @Bean
  public Object payloadFilterMeters(PayloadFilterRegistry registry, ObjectProvider<MeterRegistry> meterRegistry) {
    meterRegistry.ifAvailable(mr -> {
      for (FlowRuntime rt : registry.flows()) {
        FunctionCounter.builder("payload.filter.messages", rt, FlowRuntime::matched)
            .tag("flow", rt.id()).tag("result", "matched")
            .description("Messages accepted by the flow filter and republished").register(mr);
        FunctionCounter.builder("payload.filter.messages", rt, FlowRuntime::filteredOut)
            .tag("flow", rt.id()).tag("result", "filtered_out")
            .description("Messages rejected by the flow filter (ACKed, not republished)").register(mr);
        FunctionCounter.builder("payload.filter.messages", rt, FlowRuntime::errors)
            .tag("flow", rt.id()).tag("result", "error")
            .description("Messages that could not be evaluated (see on-error)").register(mr);
      }
    });
    return registry;
  }
}
