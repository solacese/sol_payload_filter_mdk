package com.solace.demo.payloadfilter.mi.bootstrap;

import com.solace.demo.payloadfilter.core.config.FlowDefaults;
import com.solace.demo.payloadfilter.core.config.FlowDefinition;
import com.solace.demo.payloadfilter.core.config.PayloadFilterConfig;
import com.solace.demo.payloadfilter.mi.config.FlowBindingNames;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.logging.Log;
import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.logging.DeferredLogFactory;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

/**
 * Expands every <b>business flow</b> in {@code payload-filter.flows} into the standard MDK and
 * Spring Cloud Stream properties, so that operators only maintain one short block of YAML per flow.
 *
 * <h2>Why</h2>
 *
 * An MDK workflow needs about a dozen properties spread over three namespaces
 * ({@code solace.connector.workflows.*}, {@code spring.cloud.stream.bindings.*},
 * {@code spring.cloud.stream.solace.bindings.*}). With dozens of filters per consuming team
 * (psm-instantpay alone has 31) that becomes unmanageable and error-prone. This post-processor
 * generates them from the flow definition instead:
 *
 * <pre>{@code
 * payload-filter.flows[3]:                          generated:
 *   id: banking-account-operations-purge            solace.connector.workflows.3.enabled=true
 *   source-topics: [psm/accounts/status/>]          solace.connector.workflows.3.name=banking-account-operations-purge
 *   output-topic: psm/filtered/.../purge/v1         solace.connector.workflows.3.input-bindings[0]=input-3
 *                                                   solace.connector.workflows.3.output-bindings[0]=output-3
 *                                                   solace.connector.workflows.3.transform.enabled=true
 *                                                   solace.connector.workflows.3.acknowledgment.publish-async=true
 *                                                   solace.connector.workflows.3.acknowledgment.back-pressure-threshold=2000
 *                                                   spring.cloud.stream.bindings.input-3.binder=solace
 *                                                   spring.cloud.stream.bindings.input-3.destination=pf.in.banking-account-operations-purge
 *                                                   spring.cloud.stream.bindings.input-3.group=banking-account-operations-purge
 *                                                   spring.cloud.stream.solace.bindings.input-3.consumer.provision-durable-queue=true
 *                                                   spring.cloud.stream.solace.bindings.input-3.consumer.queue-additional-subscriptions=psm/accounts/status/>
 *                                                   spring.cloud.stream.bindings.output-3.binder=solace
 *                                                   spring.cloud.stream.bindings.output-3.destination=psm/filtered/.../purge/v1
 * }</pre>
 *
 * <h2>Precedence</h2>
 *
 * The generated properties are added as the <em>lowest</em>-precedence property source. Any of them
 * can still be overridden explicitly in YAML, environment variables or command-line arguments, e.g.
 * {@code spring.cloud.stream.bindings.input-3.consumer.concurrency=4}.
 *
 * <h2>Ordering</h2>
 *
 * It must run <em>after</em> Spring Boot has loaded the config files (so that
 * {@code payload-filter.flows} is visible) and <em>before</em> the MDK's own
 * {@code WorkflowBindingEnvironmentPostProcessor}, which reads {@code solace.connector.workflows.*}
 * to declare the Spring Cloud Stream bindings. The MDK post-processor is un-ordered (lowest
 * precedence), so we use {@code LOWEST_PRECEDENCE - 100}.
 */
public class FlowBindingsEnvironmentPostProcessor implements EnvironmentPostProcessor, Ordered {

  public static final String PROPERTY_SOURCE_NAME = "payload-filter-generated-workflows";
  public static final int ORDER = Ordered.LOWEST_PRECEDENCE - 100;

  private final Log log;

  public FlowBindingsEnvironmentPostProcessor(DeferredLogFactory logFactory) {
    this.log = logFactory.getLog(FlowBindingsEnvironmentPostProcessor.class);
  }

  @Override
  public int getOrder() {
    return ORDER;
  }

  @Override
  public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
    PayloadFilterConfig config = Binder.get(environment)
        .bind(PayloadFilterConfig.PREFIX, PayloadFilterConfig.class)
        .orElse(null);
    if (config == null || config.getFlows().isEmpty()) {
      log.warn("No business flows configured under 'payload-filter.flows'. The micro-integration will not "
          + "start any workflow. Did you forget spring.config.import of payload-filter-flows.yml?");
      return;
    }
    config.validate(); // fail fast with a clear message, before any binding is created

    Map<String, Object> props = generate(config);
    environment.getPropertySources().addLast(new MapPropertySource(PROPERTY_SOURCE_NAME, props));
    if (log.isDebugEnabled()) {
      props.forEach((k, v) -> log.debug("generated " + k + "=" + v));
    }
    log.info("Generated " + props.size() + " MDK workflow/binding properties for "
        + config.enabledFlows().size() + " enabled business flow(s)");
  }

  /** Pure function: flow definitions → flat property map (visible for testing). */
  public static Map<String, Object> generate(PayloadFilterConfig config) {
    FlowDefaults d = config.getDefaults();
    Map<String, Object> p = new LinkedHashMap<>();
    List<FlowDefinition> flows = config.getFlows();
    for (int i = 0; i < flows.size(); i++) {
      FlowDefinition f = flows.get(i);
      String wf = "solace.connector.workflows." + FlowBindingNames.workflowId(i) + ".";
      String in = FlowBindingNames.input(i);
      String out = FlowBindingNames.output(i);
      if (!f.isEnabled()) {
        p.put(wf + "enabled", "false");
        continue;
      }

      // ---- MDK workflow --------------------------------------------------------------------
      p.put(wf + "enabled", "true");
      p.put(wf + "name", f.getId());
      p.put(wf + "input-bindings[0]", in);
      p.put(wf + "output-bindings[0]", out);
      // The MDK guide requires transforms to be always enabled. With no expressions configured the
      // payload passes through untouched; the filter runs in a producer interceptor.
      p.put(wf + "transform.enabled", "true");
      // Async workflow: the input message is ACKed when the republish is confirmed, without blocking.
      p.put(wf + "acknowledgment.publish-async", String.valueOf(d.isPublishAsync()));
      p.put(wf + "acknowledgment.back-pressure-threshold", String.valueOf(d.getBackPressureThreshold()));

      // ---- input binding: the flow's own queue, attracting the source topic(s) -------------------
      String sb = "spring.cloud.stream.bindings.";
      String ssb = "spring.cloud.stream.solace.bindings.";
      p.put(sb + in + ".binder", "solace");
      // With the MDK's default queue-name-expression ("destination"), destination IS the queue name.
      p.put(sb + in + ".destination", f.resolveInputQueue(d));
      // A stable group makes the binding durable (the MDK would otherwise assign a random UUID).
      p.put(sb + in + ".group", f.getId());
      p.put(sb + in + ".consumer.concurrency", String.valueOf(f.resolveConsumerConcurrency(d)));
      p.put(ssb + in + ".consumer.provision-durable-queue", String.valueOf(d.isProvisionInputQueues()));
      if (d.isProvisionInputQueues()) {
        // Each source topic becomes a topic-to-queue subscription on the input queue. This is the
        // Solace equivalent of "subscribing the SQS queue to the SNS topic".
        p.put(ssb + in + ".consumer.queue-additional-subscriptions", String.join(",", f.getSourceTopics()));
      }

      // ---- output binding: the flow's filtered topic -----------------------------------------
      p.put(sb + out + ".binder", "solace");
      p.put(sb + out + ".destination", f.getOutputTopic());
    }
    return p;
  }
}
