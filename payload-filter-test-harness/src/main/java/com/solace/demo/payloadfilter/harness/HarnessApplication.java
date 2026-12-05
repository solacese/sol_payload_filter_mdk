package com.solace.demo.payloadfilter.harness;

import com.solace.demo.payloadfilter.core.config.PayloadFilterConfig;
import java.util.Map;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.ExitCodeGenerator;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Test harness entry point. Run from the project root, choosing a mode with {@code --harness.mode}:
 *
 * <pre>
 *   java -jar payload-filter-test-harness/target/payload-filter-test-harness-1.0.0-SNAPSHOT.jar --harness.mode=validate
 *   ...                                                                                         --harness.mode=provision
 *   ...                                                                                         --harness.mode=samples
 *   ...                                                                                         --harness.mode=load [--harness.load.rate=1000 --harness.load.duration=60s]
 *   ...                                                                                         --harness.mode=cleanup
 * </pre>
 *
 * Configuration comes from {@code ./config/harness.yml}, which imports the broker connection
 * ({@code solace-broker.yml}) and the business flows ({@code payload-filter-flows.yml}) shared with
 * the micro-integration. The config file is named "harness" (not "application") so that it does
 * not clash with the micro-integration's {@code config/application.yml} in the same folder.
 */
@SpringBootApplication
@EnableConfigurationProperties({HarnessProperties.class, SolaceSessions.class})
public class HarnessApplication {

  public static void main(String[] args) {
    SpringApplication app = new SpringApplication(HarnessApplication.class);
    app.setDefaultProperties(Map.of(
        "spring.config.name", "harness",
        "spring.main.web-application-type", "none",
        "spring.main.banner-mode", "off"));
    System.exit(SpringApplication.exit(app.run(args)));
  }

  /** The shared business-flow configuration. */
  @Bean
  @ConfigurationProperties(PayloadFilterConfig.PREFIX)
  public PayloadFilterConfig payloadFilterConfig() {
    return new PayloadFilterConfig();
  }

  @Bean
  public HarnessRunner harnessRunner(HarnessProperties props, SolaceSessions sessions, PayloadFilterConfig flows) {
    return new HarnessRunner(props, sessions, flows);
  }

  /** Runs the selected mode; its result becomes the process exit code (0 = success / PASS). */
  @Bean
  public CommandLineRunner run(HarnessRunner runner) {
    return args -> runner.run();
  }

  @Bean
  public ExitCodeGenerator exitCode(HarnessRunner runner) {
    return runner::exitCode;
  }
}
