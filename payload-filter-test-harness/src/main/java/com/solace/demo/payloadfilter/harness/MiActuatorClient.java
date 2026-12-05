package com.solace.demo.payloadfilter.harness;

import com.solace.demo.payloadfilter.core.json.JsonPayloads;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads {@code /actuator/payloadfilters} from the running micro-integration, so that the report
 * can show the MI's own per-flow counters (evaluated / matched / filtered out / errors / mean
 * evaluation cost) next to the harness's end-to-end measurements. This step is best effort: if
 * the MI is not reachable it is skipped.
 */
final class MiActuatorClient {

  /** Counters of one flow, as reported by the MI. */
  record FlowCounters(long evaluated, long matched, long filteredOut, long errors, double meanEvaluationMicros) {
    FlowCounters minus(FlowCounters before) {
      if (before == null) {
        return this;
      }
      return new FlowCounters(evaluated - before.evaluated, matched - before.matched,
          filteredOut - before.filteredOut, errors - before.errors, meanEvaluationMicros);
    }
  }

  private final String baseUrl;
  private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();

  MiActuatorClient(String baseUrl) {
    this.baseUrl = baseUrl == null ? "" : baseUrl.replaceAll("/+$", "");
  }

  /** Flow id → counters, or an empty map if the MI cannot be reached. */
  @SuppressWarnings("unchecked")
  Map<String, FlowCounters> snapshot() {
    Map<String, FlowCounters> out = new HashMap<>();
    if (baseUrl.isBlank()) {
      return out;
    }
    try {
      HttpResponse<String> resp = http.send(HttpRequest.newBuilder(URI.create(baseUrl + "/payloadfilters"))
          .timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
      if (resp.statusCode() != 200) {
        return out;
      }
      Map<String, Object> body = JsonPayloads.toJsonObject(resp.body());
      for (Object o : (List<Object>) body.getOrDefault("flows", List.of())) {
        Map<String, Object> f = (Map<String, Object>) o;
        Map<String, Object> s = (Map<String, Object>) f.get("stats");
        out.put((String) f.get("id"), new FlowCounters(num(s, "evaluated"), num(s, "matched"),
            num(s, "filteredOut"), num(s, "errors"), ((Number) s.getOrDefault("meanEvaluationMicros", 0)).doubleValue()));
      }
    } catch (Exception e) {
      // MI not running locally / actuator not reachable: report without MI counters
    }
    return out;
  }

  private static long num(Map<String, Object> m, String k) {
    Object v = m.get(k);
    return v instanceof Number n ? n.longValue() : 0L;
  }
}
