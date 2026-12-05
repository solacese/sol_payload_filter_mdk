package com.solace.demo.payloadfilter.harness;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Harness settings, bound from {@code harness.*} in {@code config/harness.yml}. Every value can be
 * overridden on the command line, e.g. {@code --harness.mode=load --harness.load.rate=500}.
 */
@ConfigurationProperties("harness")
public class HarnessProperties {

  /** validate | provision | samples | load | cleanup */
  private String mode = "load";

  /** Seed of the event generator: the same seed reproduces the same event stream. */
  private long seed = 20261130L;

  /** TEXT (Solace TextMessage) or BYTES (BytesMessage). Both carry the JSON body. */
  private String messageType = "TEXT";

  /** Directory for the Markdown reports. */
  private String reportDir = "./reports";

  /** Base URL of the micro-integration actuator, used to put the MI's own counters in the report. Empty disables it. */
  private String miActuatorUrl = "http://localhost:8090/actuator";

  /** Also create / delete the MI input queues (only needed when the MI runs with provision-input-queues=false). */
  private boolean includeInputQueues = false;

  private Load load = new Load();

  /** Relative weights of each source event type in the generated traffic. */
  private Map<String, Integer> trafficMix = new LinkedHashMap<>();

  public static class Load {
    /** Target publish rate (messages per second) on the source topics. */
    private int rate = 1000;

    /** How long to publish at the target rate. */
    private Duration duration = Duration.ofSeconds(60);

    /** Maximum time to wait, after publishing stops, for all expected deliveries to arrive. */
    private Duration drainTimeout = Duration.ofSeconds(60);

    /**
     * Fraction of published messages that are deliberately not JSON, to show the on-error
     * policy (DROP = SNS behaviour). 0 disables them.
     */
    private double invalidJsonRatio = 0.001;

    /** Required fraction of the target rate for the throughput check to pass. */
    private double minRateRatio = 0.97;

    public int getRate() {
      return rate;
    }

    public void setRate(int rate) {
      this.rate = rate;
    }

    public Duration getDuration() {
      return duration;
    }

    public void setDuration(Duration duration) {
      this.duration = duration;
    }

    public Duration getDrainTimeout() {
      return drainTimeout;
    }

    public void setDrainTimeout(Duration drainTimeout) {
      this.drainTimeout = drainTimeout;
    }

    public double getInvalidJsonRatio() {
      return invalidJsonRatio;
    }

    public void setInvalidJsonRatio(double invalidJsonRatio) {
      this.invalidJsonRatio = invalidJsonRatio;
    }

    public double getMinRateRatio() {
      return minRateRatio;
    }

    public void setMinRateRatio(double minRateRatio) {
      this.minRateRatio = minRateRatio;
    }
  }

  public String getMode() {
    return mode;
  }

  public void setMode(String mode) {
    this.mode = mode;
  }

  public long getSeed() {
    return seed;
  }

  public void setSeed(long seed) {
    this.seed = seed;
  }

  public String getMessageType() {
    return messageType;
  }

  public void setMessageType(String messageType) {
    this.messageType = messageType;
  }

  public String getReportDir() {
    return reportDir;
  }

  public void setReportDir(String reportDir) {
    this.reportDir = reportDir;
  }

  public String getMiActuatorUrl() {
    return miActuatorUrl;
  }

  public void setMiActuatorUrl(String miActuatorUrl) {
    this.miActuatorUrl = miActuatorUrl;
  }

  public boolean isIncludeInputQueues() {
    return includeInputQueues;
  }

  public void setIncludeInputQueues(boolean includeInputQueues) {
    this.includeInputQueues = includeInputQueues;
  }

  public Load getLoad() {
    return load;
  }

  public void setLoad(Load load) {
    this.load = load;
  }

  public Map<String, Integer> getTrafficMix() {
    return trafficMix;
  }

  public void setTrafficMix(Map<String, Integer> trafficMix) {
    this.trafficMix = trafficMix;
  }
}
