package com.solace.demo.payloadfilter.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.solace.demo.payloadfilter.core.sns.SnsFilterPolicyCompiler;
import com.solace.demo.payloadfilter.core.spel.SpelPayloadFilter;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Executable specification: every SNS payload-filtering rule this demo claims to support, checked
 * through the full path SNS policy JSON → SpEL → evaluation against a JSON body.
 *
 * <p>The cases come from the AWS SNS developer guide ("Subscription filter policies", "String value
 * matching", "Numeric value matching", "Key matching", "AND/OR logic") and from the PSM examples in
 * the project brief.
 */
class SnsSemanticsTest {

  /** Compiles {@code policy} and evaluates it against {@code body}. */
  static boolean sns(String policy, String body) {
    String spel = SnsFilterPolicyCompiler.compile(policy);
    return SpelPayloadFilter.compile("test", spel).matchesPayload(body, Map.of());
  }

  static boolean spel(String spel, String body) {
    return SpelPayloadFilter.compile("test", spel).matchesPayload(body, Map.of());
  }

  @Nested
  @DisplayName("psm-cashmgt: earmark flow (example from the brief)")
  class Earmark {
    static final String POLICY = """
        {
          "event_type": ["platform-authorization"],
          "data": {
            "category": ["AUTHORIZATION"],
            "operation": ["CASH_OUT"],
            "response_code": ["00"],
            "metadata": {
              "corporate_metadata": {
                "earmark_id": [{ "exists": true }]
              }
            }
          }
        }""";

    @Test
    void approvedCashOutWithEarmarkMatches() {
      assertThat(sns(POLICY, """
          {"event_type":"platform-authorization","data":{"category":"AUTHORIZATION","operation":"CASH_OUT",
           "response_code":"00","amount":120.5,"metadata":{"corporate_metadata":{"earmark_id":"EM-1"}}}}""")).isTrue();
    }

    @Test
    void withoutEarmarkDoesNotMatch() {
      assertThat(sns(POLICY, """
          {"event_type":"platform-authorization","data":{"category":"AUTHORIZATION","operation":"CASH_OUT",
           "response_code":"00","metadata":{"corporate_metadata":{}}}}""")).isFalse();
    }

    @Test
    void declinedDoesNotMatch() {
      assertThat(sns(POLICY, """
          {"event_type":"platform-authorization","data":{"category":"AUTHORIZATION","operation":"CASH_OUT",
           "response_code":"51","metadata":{"corporate_metadata":{"earmark_id":"EM-1"}}}}""")).isFalse();
    }

    @Test
    void compilesToReadableSpel() {
      assertThat(SnsFilterPolicyCompiler.compile(POLICY)).isEqualTo("""
          anyOf('event_type', 'platform-authorization')
            and (anyOf('data.category', 'AUTHORIZATION') and anyOf('data.operation', 'CASH_OUT') \
          and anyOf('data.response_code', '00') and exists('data.metadata.corporate_metadata.earmark_id'))""");
    }
  }

  @Nested
  @DisplayName("Exact / anything-but string matching (AWS docs)")
  class Strings {
    @Test
    void exactMatchOrWithinKey() {
      String p = "{\"customer_interests\": [\"rugby\", \"tennis\"]}";
      assertThat(sns(p, "{\"customer_interests\":\"rugby\"}")).isTrue();
      assertThat(sns(p, "{\"customer_interests\":\"tennis\"}")).isTrue();
      assertThat(sns(p, "{\"customer_interests\":\"baseball\"}")).isFalse();
      assertThat(sns(p, "{\"customer_interests\":[\"baseball\",\"rugby\"]}")).isTrue(); // any element
      assertThat(sns(p, "{}")).isFalse();
    }

    @Test
    void anythingBut() {
      String p = "{\"customer_interests\": [{\"anything-but\": [\"rugby\", \"tennis\"]}]}";
      assertThat(sns(p, "{\"customer_interests\":\"baseball\"}")).isTrue();
      assertThat(sns(p, "{\"customer_interests\":\"rugby\"}")).isFalse();
      assertThat(sns(p, "{\"customer_interests\":[\"rugby\",\"baseball\"]}")).isTrue(); // per AWS docs
      assertThat(sns(p, "{\"customer_interests\":[\"rugby\"]}")).isFalse();
      assertThat(sns(p, "{}")).as("missing key never matches anything-but").isFalse();
    }

    @Test
    void anythingButCombinedWithExistsFalse() {
      String p = "{\"origin\": [{\"anything-but\": \"MIGRATION\"}, {\"exists\": false}]}";
      assertThat(sns(p, "{\"origin\":\"NETWORK\"}")).isTrue();
      assertThat(sns(p, "{}")).isTrue();
      assertThat(sns(p, "{\"origin\":\"MIGRATION\"}")).isFalse();
    }

    @Test
    void anythingButPrefixSuffixWildcard() {
      assertThat(sns("{\"event\":[{\"anything-but\":{\"prefix\":\"order-\"}}]}", "{\"event\":\"order_number\"}")).isTrue();
      assertThat(sns("{\"event\":[{\"anything-but\":{\"prefix\":\"order-\"}}]}", "{\"event\":\"order-cancelled\"}")).isFalse();
      assertThat(sns("{\"c\":[{\"anything-but\":{\"suffix\":\"ball\"}}]}", "{\"c\":[\"baseball\",\"basketball\"]}")).isFalse();
      assertThat(sns("{\"c\":[{\"anything-but\":{\"suffix\":\"ball\"}}]}", "{\"c\":[\"hockey\"]}")).isTrue();
      assertThat(sns("{\"c\":[{\"anything-but\":{\"wildcard\":\"*ball\"}}]}", "{\"c\":[\"baseball\"]}")).isFalse();
    }

    @Test
    void prefixSuffixIgnoreCaseWildcard() {
      assertThat(sns("{\"c\":[{\"prefix\":\"bas\"}]}", "{\"c\":\"basketball\"}")).isTrue();
      assertThat(sns("{\"c\":[{\"prefix\":\"bas\"}]}", "{\"c\":\"rugby\"}")).isFalse();
      assertThat(sns("{\"c\":[{\"suffix\":\"ball\"}]}", "{\"c\":\"baseball\"}")).isTrue();
      assertThat(sns("{\"c\":[{\"equals-ignore-case\":\"tennis\"}]}", "{\"c\":\"TeNNis\"}")).isTrue();
      assertThat(sns("{\"c\":[{\"wildcard\":\"*ball\"}]}", "{\"c\":\"basketball\"}")).isTrue();
      assertThat(sns("{\"c\":[{\"wildcard\":\"a*c\"}]}", "{\"c\":\"a.c\"}")).isTrue();
      assertThat(sns("{\"c\":[{\"wildcard\":\"a*c\"}]}", "{\"c\":\"ab\"}")).isFalse();
    }

    @Test
    void cidr() {
      String p = "{\"source_ip\":[{\"cidr\":\"10.0.0.0/24\"}]}";
      assertThat(sns(p, "{\"source_ip\":\"10.0.0.255\"}")).isTrue();
      assertThat(sns(p, "{\"source_ip\":\"10.1.1.0\"}")).isFalse();
      assertThat(sns(p, "{\"source_ip\":\"not-an-ip\"}")).isFalse();
    }
  }

  @Nested
  @DisplayName("Numeric matching (AWS docs)")
  class Numbers {
    @Test
    void exactAndTypeSensitive() {
      assertThat(sns("{\"price\":[100]}", "{\"price\":100}")).isTrue();
      assertThat(sns("{\"price\":[100]}", "{\"price\":100.0}")).isTrue();
      assertThat(sns("{\"price\":[100]}", "{\"price\":\"100\"}")).as("string vs number").isFalse();
      assertThat(sns("{\"code\":[\"110300\"]}", "{\"code\":110300}")).as("number vs string").isFalse();
    }

    @Test
    void ranges() {
      String p = "{\"price\":[{\"numeric\":[\">\", 0, \"<=\", 150]}]}";
      assertThat(sns(p, "{\"price\":0}")).isFalse();
      assertThat(sns(p, "{\"price\":0.01}")).isTrue();
      assertThat(sns(p, "{\"price\":150}")).isTrue();
      assertThat(sns(p, "{\"price\":150.5}")).isFalse();
      assertThat(sns(p, "{\"price\":\"75\"}")).isFalse();
      assertThat(sns("{\"price\":[{\"numeric\":[\"=\", 301.5]}]}", "{\"price\":301.5}")).isTrue();
    }

    @Test
    void numericAnythingBut() {
      String p = "{\"price\":[{\"anything-but\":[100, 500]}]}";
      assertThat(sns(p, "{\"price\":100}")).isFalse();
      assertThat(sns(p, "{\"price\":101}")).isTrue();
    }
  }

  @Nested
  @DisplayName("Key matching, AND / OR / $or")
  class Logic {
    @Test
    void exists() {
      assertThat(sns("{\"store\":[{\"exists\":true}]}", "{\"store\":\"example_corp\"}")).isTrue();
      assertThat(sns("{\"store\":[{\"exists\":true}]}", "{\"store\":null}")).isTrue();
      assertThat(sns("{\"store\":[{\"exists\":true}]}", "{}")).isFalse();
      assertThat(sns("{\"store\":[{\"exists\":false}]}", "{}")).isTrue();
      assertThat(sns("{\"store\":[{\"exists\":false}]}", "{\"store\":\"x\"}")).isFalse();
    }

    @Test
    void andAcrossKeys() {
      String p = "{\"a\":[\"1\"],\"b\":[\"2\"]}";
      assertThat(sns(p, "{\"a\":\"1\",\"b\":\"2\"}")).isTrue();
      assertThat(sns(p, "{\"a\":\"1\",\"b\":\"3\"}")).isFalse();
    }

    @Test
    void orOperator() {
      String p = """
          {"source":["aws.cloudwatch"],
           "$or":[ {"metricName":["CPUUtilization","ReadLatency"]},
                   {"namespace":["AWS/EC2","AWS/ES"]} ]}""";
      assertThat(sns(p, "{\"source\":\"aws.cloudwatch\",\"metricName\":\"ReadLatency\"}")).isTrue();
      assertThat(sns(p, "{\"source\":\"aws.cloudwatch\",\"namespace\":\"AWS/ES\"}")).isTrue();
      assertThat(sns(p, "{\"source\":\"aws.cloudwatch\",\"namespace\":\"AWS/S3\"}")).isFalse();
      assertThat(sns(p, "{\"source\":\"other\",\"metricName\":\"ReadLatency\"}")).isFalse();
    }

    @Test
    void booleansAndNestedArraysOfObjects() {
      assertThat(sns("{\"data\":{\"transaction_type\":{\"is_credit\":[true]}}}",
          "{\"data\":{\"transaction_type\":{\"is_credit\":true}}}")).isTrue();
      assertThat(sns("{\"data\":{\"transaction_type\":{\"is_credit\":[true]}}}",
          "{\"data\":{\"transaction_type\":{\"is_credit\":\"true\"}}}")).isFalse();
      assertThat(sns("{\"items\":{\"sku\":[\"B\"]}}", "{\"items\":[{\"sku\":\"A\"},{\"sku\":\"B\"}]}")).isTrue();
    }
  }

  @Nested
  @DisplayName("SpEL-only capabilities and safety")
  class SpelExtras {
    @Test
    void propertyNavigationIsNullSafe() {
      String f = "payload.data?.new_status?.status == 'PURGE'";
      assertThat(spel(f, "{\"data\":{\"new_status\":{\"status\":\"PURGE\"}}}")).isTrue();
      assertThat(spel(f, "{\"data\":{}}")).isFalse();
      assertThat(spel(f, "{}")).isFalse();
    }

    @Test
    void crossFieldComparisonNotPossibleInSns() {
      String f = "value('data.amount') > value('data.limit')";
      assertThat(spel(f, "{\"data\":{\"amount\":200,\"limit\":100}}")).isTrue();
      assertThat(spel(f, "{\"data\":{\"amount\":50,\"limit\":100}}")).isFalse();
    }

    @Test
    void inlineListArgument() {
      assertThat(spel("anyOf('data.org_id', {'ORG-1','ORG-2'})", "{\"data\":{\"org_id\":\"ORG-2\"}}")).isTrue();
    }

    @Test
    void typosFailFastEvenBehindShortCircuit() {
      assertThatThrownBy(() -> SpelPayloadFilter.compile("t", "anyOf('a','x') and anyof('b','y')"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("unknown filter operator 'anyof()'");
    }

    @Test
    void typeReferencesAreBlocked() {
      assertThatThrownBy(() -> spel("T(java.lang.Runtime).getRuntime().exec('calc') != null", "{}"))
          .isInstanceOf(RuntimeException.class);
    }

    @Test
    void nonBooleanExpressionIsRejected() {
      assertThatThrownBy(() -> SpelPayloadFilter.compile("t", "'hello'"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("must return a boolean");
    }

    @Test
    void nonJsonPayloadIsRejected() {
      SpelPayloadFilter f = SpelPayloadFilter.compile("t", "exists('a')");
      assertThatThrownBy(() -> f.matchesPayload("not json", Map.of()))
          .isInstanceOf(com.solace.demo.payloadfilter.core.json.JsonPayloads.NotJsonObjectException.class);
      assertThatThrownBy(() -> f.matchesPayload("[1,2]", Map.of()))
          .isInstanceOf(com.solace.demo.payloadfilter.core.json.JsonPayloads.NotJsonObjectException.class);
    }

    @Test
    void invalidPolicyIsRejected() {
      assertThatThrownBy(() -> SnsFilterPolicyCompiler.compile("{\"a\":[{\"between\":[1,2]}]}"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("unsupported SNS operator");
    }
  }
}
