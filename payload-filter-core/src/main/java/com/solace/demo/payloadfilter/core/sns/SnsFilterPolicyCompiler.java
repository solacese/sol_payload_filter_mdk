package com.solace.demo.payloadfilter.core.sns;

import com.solace.demo.payloadfilter.core.json.JsonPayloads;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.core.type.TypeReference;

/**
 * Compiles an Amazon SNS <b>subscription filter policy</b> (scope {@code MessageBody}) into the
 * equivalent SpEL expression understood by
 * {@link com.solace.demo.payloadfilter.core.spel.SpelPayloadFilter}.
 *
 * <p>This lets teams migrating from SNS/SQS copy their existing filter policies verbatim into the
 * Solace flow configuration. The generated SpEL is logged at start-up so that the two notations
 * can be compared and the policy can later be maintained as SpEL if preferred.
 *
 * <h2>Example</h2>
 *
 * <pre>{@code
 * {                                                  anyOf('event_type', 'platform-authorization')
 *   "event_type": ["platform-authorization"],        and anyOf('data.category', 'AUTHORIZATION')
 *   "data": {                                         and anyOf('data.operation', 'CASH_OUT')
 *     "category": ["AUTHORIZATION"],         ==>     and anyOf('data.response_code', '00')
 *     "operation": ["CASH_OUT"],                     and exists('data.metadata.corporate_metadata.earmark_id')
 *     "response_code": ["00"],
 *     "metadata": { "corporate_metadata": {
 *         "earmark_id": [{ "exists": true }] } }
 *   }
 * }
 * }</pre>
 *
 * <h2>Grammar supported</h2>
 *
 * <ul>
 *   <li>Several keys in one object: AND.
 *   <li>Nested objects: dotted paths ({@code data.metadata.corporate_metadata.earmark_id}).
 *   <li>Array of values for one key: OR. Scalars ({@code "a"}, {@code 100}, {@code true},
 *       {@code null}) are grouped into one {@code anyOf(...)}.
 *   <li>Operators: {@code exists}, {@code anything-but} (list / scalar / {@code prefix} /
 *       {@code suffix} / {@code wildcard}), {@code prefix}, {@code suffix},
 *       {@code equals-ignore-case}, {@code wildcard}, {@code numeric}, {@code cidr}.
 *   <li>{@code "$or": [ {...}, {...} ]} at any level.
 * </ul>
 *
 * Anything else fails fast with a descriptive {@link IllegalArgumentException} at start-up.
 */
public final class SnsFilterPolicyCompiler {

  private SnsFilterPolicyCompiler() {}

  /** Compiles a JSON filter policy into a SpEL boolean expression. */
  public static String compile(String policyJson) {
    Map<String, Object> policy;
    try {
      policy = JsonPayloads.mapper().readValue(policyJson, new TypeReference<Map<String, Object>>() {});
    } catch (RuntimeException e) {
      throw new IllegalArgumentException("SNS filter policy is not a valid JSON object: " + e.getMessage(), e);
    }
    if (policy == null || policy.isEmpty()) {
      throw new IllegalArgumentException("SNS filter policy must contain at least one key");
    }
    return compileObject(policy, "", true);
  }

  // ---------------------------------------------------------------------------------------------

  @SuppressWarnings("unchecked")
  private static String compileObject(Map<String, Object> node, String prefix, boolean topLevel) {
    List<String> conjuncts = new ArrayList<>();
    for (Map.Entry<String, Object> e : node.entrySet()) {
      String key = e.getKey();
      Object value = e.getValue();
      if ("$or".equals(key)) {
        if (!(value instanceof List<?> alternatives) || alternatives.size() < 2) {
          throw new IllegalArgumentException("\"$or\" must be an array of at least two policy objects");
        }
        List<String> disjuncts = new ArrayList<>();
        for (Object alt : alternatives) {
          if (!(alt instanceof Map<?, ?> altMap)) {
            throw new IllegalArgumentException("every \"$or\" alternative must be a JSON object, got: " + alt);
          }
          disjuncts.add(compileObject((Map<String, Object>) altMap, prefix, false));
        }
        conjuncts.add(group(disjuncts, " or "));
        continue;
      }
      String path = prefix.isEmpty() ? key : prefix + "." + key;
      if (value instanceof Map<?, ?> nested) {
        conjuncts.add(compileObject((Map<String, Object>) nested, path, false));
      } else if (value instanceof List<?> list) {
        conjuncts.add(compileValueList(path, list));
      } else {
        // SNS requires arrays; accept a bare scalar leniently as a one-element array.
        conjuncts.add(compileValueList(path, List.of(value == null ? NULL_SENTINEL : value)));
      }
    }
    String joined = String.join(topLevel ? "\n  and " : " and ", conjuncts);
    return (!topLevel && conjuncts.size() > 1) ? "(" + joined + ")" : joined;
  }

  private static final Object NULL_SENTINEL = new Object();

  @SuppressWarnings("unchecked")
  private static String compileValueList(String path, List<?> values) {
    if (values.isEmpty()) {
      throw new IllegalArgumentException("key '" + path + "' has an empty value array");
    }
    List<String> scalars = new ArrayList<>();
    List<String> disjuncts = new ArrayList<>();
    for (Object v : values) {
      if (v instanceof Map<?, ?> op) {
        disjuncts.add(compileOperator(path, (Map<String, Object>) op));
      } else if (v instanceof List<?>) {
        throw new IllegalArgumentException("key '" + path + "': nested arrays are not valid in a filter policy");
      } else {
        scalars.add(literal(v == NULL_SENTINEL ? null : v));
      }
    }
    if (!scalars.isEmpty()) {
      disjuncts.add(0, "anyOf(" + literal(path) + ", " + String.join(", ", scalars) + ")");
    }
    return group(disjuncts, " or ");
  }

  private static String compileOperator(String path, Map<String, Object> op) {
    if (op.size() != 1) {
      throw new IllegalArgumentException("key '" + path + "': each operator object must have exactly one key, got " + op.keySet());
    }
    Map.Entry<String, Object> e = op.entrySet().iterator().next();
    String name = e.getKey();
    Object arg = e.getValue();
    String p = literal(path);
    return switch (name) {
      case "exists" -> {
        if (!(arg instanceof Boolean b)) {
          throw new IllegalArgumentException("key '" + path + "': \"exists\" expects true or false");
        }
        yield b ? "exists(" + p + ")" : "absent(" + p + ")";
      }
      case "prefix" -> "prefix(" + p + ", " + stringLiteral(path, name, arg) + ")";
      case "suffix" -> "suffix(" + p + ", " + stringLiteral(path, name, arg) + ")";
      case "wildcard" -> "wildcard(" + p + ", " + stringLiteral(path, name, arg) + ")";
      case "equals-ignore-case" -> "equalsIgnoreCase(" + p + ", " + stringLiteral(path, name, arg) + ")";
      case "cidr" -> "cidr(" + p + ", " + stringLiteral(path, name, arg) + ")";
      case "numeric" -> compileNumeric(path, arg);
      case "anything-but" -> compileAnythingBut(path, arg);
      default -> throw new IllegalArgumentException("key '" + path + "': unsupported SNS operator \"" + name + "\"");
    };
  }

  private static String compileNumeric(String path, Object arg) {
    if (!(arg instanceof List<?> list) || list.isEmpty() || list.size() % 2 != 0) {
      throw new IllegalArgumentException("key '" + path + "': \"numeric\" expects [op, value, (op, value)]");
    }
    List<String> args = new ArrayList<>();
    args.add(literal(path));
    for (int i = 0; i < list.size(); i += 2) {
      Object operator = list.get(i);
      Object bound = list.get(i + 1);
      if (!(operator instanceof String s) || !List.of("=", ">", ">=", "<", "<=").contains(s)) {
        throw new IllegalArgumentException("key '" + path + "': invalid numeric operator " + operator);
      }
      if (!(bound instanceof Number)) {
        throw new IllegalArgumentException("key '" + path + "': numeric bound must be a number, got " + bound);
      }
      args.add(literal(operator));
      args.add(literal(bound));
    }
    return "numeric(" + String.join(", ", args) + ")";
  }

  private static String compileAnythingBut(String path, Object arg) {
    String p = literal(path);
    if (arg instanceof Map<?, ?> m) {
      if (m.size() != 1) {
        throw new IllegalArgumentException("key '" + path + "': \"anything-but\" object must have one key");
      }
      Map.Entry<?, ?> e = m.entrySet().iterator().next();
      String inner = String.valueOf(e.getKey());
      String value = stringLiteral(path, "anything-but." + inner, e.getValue());
      return switch (inner) {
        case "prefix" -> "anythingButPrefix(" + p + ", " + value + ")";
        case "suffix" -> "anythingButSuffix(" + p + ", " + value + ")";
        case "wildcard" -> "anythingButWildcard(" + p + ", " + value + ")";
        default -> throw new IllegalArgumentException("key '" + path + "': unsupported anything-but operator \"" + inner + "\"");
      };
    }
    List<?> excluded = (arg instanceof List<?> l) ? l : List.of(arg);
    if (excluded.isEmpty()) {
      throw new IllegalArgumentException("key '" + path + "': \"anything-but\" list is empty");
    }
    List<String> args = new ArrayList<>();
    args.add(p);
    for (Object x : excluded) {
      if (x instanceof Map || x instanceof List) {
        throw new IllegalArgumentException("key '" + path + "': \"anything-but\" values must be scalars");
      }
      args.add(literal(x));
    }
    return "anythingBut(" + String.join(", ", args) + ")";
  }

  private static String stringLiteral(String path, String operator, Object arg) {
    if (!(arg instanceof String)) {
      throw new IllegalArgumentException("key '" + path + "': \"" + operator + "\" expects a string, got " + arg);
    }
    return literal(arg);
  }

  /** Renders a JSON scalar as a SpEL literal. */
  static String literal(Object v) {
    if (v == null) {
      return "null";
    }
    if (v instanceof String s) {
      return "'" + s.replace("'", "''") + "'";
    }
    if (v instanceof Boolean b) {
      return b.toString();
    }
    if (v instanceof Integer || v instanceof Short || v instanceof Byte) {
      return v.toString();
    }
    if (v instanceof Long l) {
      return (l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE) ? l.toString() : l + "L";
    }
    if (v instanceof BigInteger bi) {
      return bi.bitLength() < 32 ? bi.toString() : bi.longValueExact() + "L";
    }
    if (v instanceof BigDecimal bd) {
      return Double.toString(bd.doubleValue());
    }
    if (v instanceof Number n) {
      return Double.toString(n.doubleValue());
    }
    throw new IllegalArgumentException("unsupported literal type: " + v.getClass().getName());
  }

  private static String group(List<String> parts, String operator) {
    return parts.size() == 1 ? parts.get(0) : "(" + String.join(operator, parts) + ")";
  }
}
