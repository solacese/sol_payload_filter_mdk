package com.solace.demo.payloadfilter.harness;

import java.time.Instant;

/** Wall-clock time in microseconds since the epoch (publisher and consumers run in the same JVM). */
final class EpochMicros {

  private EpochMicros() {}

  static long now() {
    Instant i = Instant.now();
    return i.getEpochSecond() * 1_000_000L + i.getNano() / 1_000L;
  }
}
