package com.solace.demo.payloadfilter.core.spel;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * The <b>root object</b> of every filter expression, i.e. "the message" that a SpEL filter is
 * evaluated against.
 *
 * <p>Every public method below can be called directly from the SpEL expression without a prefix,
 * because SpEL resolves unqualified method calls against the root object. Each method mirrors one
 * Amazon SNS payload-based filter-policy operator, with the same semantics:
 *
 * <table>
 *   <caption>SNS operator → SpEL method</caption>
 *   <tr><th>SNS filter policy</th><th>SpEL</th></tr>
 *   <tr><td>{@code "k": ["a", "b"]}</td><td>{@code anyOf('k', 'a', 'b')}</td></tr>
 *   <tr><td>{@code "k": [100]}</td><td>{@code anyOf('k', 100)}</td></tr>
 *   <tr><td>{@code "k": [{"anything-but": ["a","b"]}]}</td><td>{@code anythingBut('k', 'a', 'b')}</td></tr>
 *   <tr><td>{@code "k": [{"anything-but": {"prefix": "x"}}]}</td><td>{@code anythingButPrefix('k', 'x')}</td></tr>
 *   <tr><td>{@code "k": [{"anything-but": {"suffix": "x"}}]}</td><td>{@code anythingButSuffix('k', 'x')}</td></tr>
 *   <tr><td>{@code "k": [{"anything-but": {"wildcard": "*x"}}]}</td><td>{@code anythingButWildcard('k', '*x')}</td></tr>
 *   <tr><td>{@code "k": [{"prefix": "x"}]}</td><td>{@code prefix('k', 'x')}</td></tr>
 *   <tr><td>{@code "k": [{"suffix": "x"}]}</td><td>{@code suffix('k', 'x')}</td></tr>
 *   <tr><td>{@code "k": [{"equals-ignore-case": "x"}]}</td><td>{@code equalsIgnoreCase('k', 'x')}</td></tr>
 *   <tr><td>{@code "k": [{"wildcard": "a*b"}]}</td><td>{@code wildcard('k', 'a*b')}</td></tr>
 *   <tr><td>{@code "k": [{"numeric": [">", 0, "<=", 150]}]}</td><td>{@code numeric('k', '>', 0, '<=', 150)}</td></tr>
 *   <tr><td>{@code "k": [{"exists": true}]}</td><td>{@code exists('k')}</td></tr>
 *   <tr><td>{@code "k": [{"exists": false}]}</td><td>{@code absent('k')}</td></tr>
 *   <tr><td>{@code "k": [{"cidr": "10.0.0.0/24"}]}</td><td>{@code cidr('k', '10.0.0.0/24')}</td></tr>
 *   <tr><td>nested objects {@code {"data": {"k": [...]}}}</td><td>dotted path {@code 'data.k'}</td></tr>
 *   <tr><td>several keys (AND)</td><td>{@code ... and ...}</td></tr>
 *   <tr><td>several values for one key (OR)</td><td>{@code ... or ...} / several arguments</td></tr>
 *   <tr><td>{@code "$or": [ {...}, {...} ]}</td><td>{@code ( ... ) or ( ... )}</td></tr>
 * </table>
 *
 * <p>Semantics shared by every operator, as in SNS:
 *
 * <ul>
 *   <li>A missing key never matches, except for {@link #absent(String)}.
 *   <li>If the field holds an array, the condition matches when <em>any</em> element matches. For
 *       anything-but, it matches when any element is <em>not</em> excluded, as documented by AWS.
 *   <li>Matching is type-sensitive: the string {@code "100"} does not equal the number
 *       {@code 100}, and {@code numeric} only matches JSON numbers.
 * </ul>
 *
 * <p>Besides the methods, a SpEL filter can navigate the body directly with property syntax:
 * {@code payload.data?.new_status?.status == 'PURGE'}. Missing keys read as {@code null} and
 * {@code ?.} is the null-safe navigator. Message headers / Solace user properties are available
 * as {@code headers['name']}.
 *
 * <p>Instances are cheap and immutable, and one is created per message per flow.
 */
public final class FilterMessage {

  private static final Map<String, Pattern> WILDCARD_CACHE = new ConcurrentHashMap<>();
  private static final Map<String, Cidr> CIDR_CACHE = new ConcurrentHashMap<>();

  private final Map<String, Object> payload;
  private final Map<String, Object> headers;

  public FilterMessage(Map<String, Object> payload, Map<String, Object> headers) {
    this.payload = payload;
    this.headers = headers == null ? Map.of() : headers;
  }

  // ---------------------------------------------------------------------------------------------
  // Direct access (property-style SpEL: payload.data?.category, headers['x'])
  // ---------------------------------------------------------------------------------------------

  /** The parsed JSON body. SpEL: {@code payload.data?.category}. */
  public Map<String, Object> getPayload() {
    return payload;
  }

  /** The message headers (Solace user properties and binder headers). SpEL: {@code headers['pf_flow_id']}. */
  public Map<String, Object> getHeaders() {
    return headers;
  }

  /** First value at {@code path}, or {@code null} if absent. SpEL: {@code value('data.amount') > 100}. */
  public Object value(String path) {
    List<Object> values = PayloadPath.resolve(payload, path);
    return values.isEmpty() ? null : values.get(0);
  }

  /** All values at {@code path} (array fields flattened), or an empty list if absent. */
  public List<Object> values(String path) {
    List<Object> values = PayloadPath.resolve(payload, path);
    return PayloadPath.isAbsent(values) ? List.of() : values;
  }

  // ---------------------------------------------------------------------------------------------
  // Key matching
  // ---------------------------------------------------------------------------------------------

  /** SNS {@code {"exists": true}}: the key is present (with any value, including null). */
  public boolean exists(String path) {
    return !PayloadPath.isAbsent(PayloadPath.resolve(payload, path));
  }

  /** SNS {@code {"exists": false}}: the key is not present. */
  public boolean absent(String path) {
    return !exists(path);
  }

  // ---------------------------------------------------------------------------------------------
  // Exact matching / anything-but
  // ---------------------------------------------------------------------------------------------

  /**
   * SNS exact match {@code "k": ["a", "b", 100, true]}: true if any value at {@code path} equals any
   * of the candidates. Strings, numbers, booleans and null can be mixed. Numbers are compared by
   * numeric value ({@code 100 == 100.0}).
   */
  public boolean anyOf(String path, Object... candidates) {
    List<Object> values = PayloadPath.resolve(payload, path);
    if (PayloadPath.isAbsent(values)) {
      return false;
    }
    List<Object> flat = flatten(candidates);
    for (Object v : values) {
      for (Object c : flat) {
        if (jsonEquals(v, c)) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * SNS {@code {"anything-but": [...]}}: the key is present and at least one of its values is
   * none of the excluded values. A missing key does not match; combine with {@code absent(...)} if
   * that is wanted.
   */
  public boolean anythingBut(String path, Object... excluded) {
    List<Object> values = PayloadPath.resolve(payload, path);
    if (PayloadPath.isAbsent(values)) {
      return false;
    }
    List<Object> flat = flatten(excluded);
    outer:
    for (Object v : values) {
      for (Object e : flat) {
        if (jsonEquals(v, e)) {
          continue outer;
        }
      }
      return true; // this value is not excluded
    }
    return false;
  }

  // ---------------------------------------------------------------------------------------------
  // String matching
  // ---------------------------------------------------------------------------------------------

  /** SNS {@code {"prefix": "x"}}: any string value starts with {@code prefix}. */
  public boolean prefix(String path, String prefix) {
    for (Object v : values(path)) {
      if (v instanceof String s && s.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  /** SNS {@code {"suffix": "x"}}: any string value ends with {@code suffix}. */
  public boolean suffix(String path, String suffix) {
    for (Object v : values(path)) {
      if (v instanceof String s && s.endsWith(suffix)) {
        return true;
      }
    }
    return false;
  }

  /** SNS {@code {"equals-ignore-case": "x"}}: any string value equals one candidate, ignoring case. */
  public boolean equalsIgnoreCase(String path, String... candidates) {
    for (Object v : values(path)) {
      if (v instanceof String s) {
        for (String c : candidates) {
          if (s.equalsIgnoreCase(c)) {
            return true;
          }
        }
      }
    }
    return false;
  }

  /** SNS {@code {"wildcard": "a*b"}}: any string value matches the glob, where {@code *} is any run of characters. */
  public boolean wildcard(String path, String glob) {
    Pattern p = wildcardPattern(glob);
    for (Object v : values(path)) {
      if (v instanceof String s && p.matcher(s).matches()) {
        return true;
      }
    }
    return false;
  }

  /** SNS {@code {"anything-but": {"prefix": "x"}}}: present, and some value does not start with {@code prefix}. */
  public boolean anythingButPrefix(String path, String prefix) {
    List<Object> values = PayloadPath.resolve(payload, path);
    if (PayloadPath.isAbsent(values)) {
      return false;
    }
    for (Object v : values) {
      if (!(v instanceof String s && s.startsWith(prefix))) {
        return true;
      }
    }
    return false;
  }

  /** SNS {@code {"anything-but": {"suffix": "x"}}}: present, and some value does not end with {@code suffix}. */
  public boolean anythingButSuffix(String path, String suffix) {
    List<Object> values = PayloadPath.resolve(payload, path);
    if (PayloadPath.isAbsent(values)) {
      return false;
    }
    for (Object v : values) {
      if (!(v instanceof String s && s.endsWith(suffix))) {
        return true;
      }
    }
    return false;
  }

  /** SNS {@code {"anything-but": {"wildcard": "*x"}}}: present, and some value does not match the glob. */
  public boolean anythingButWildcard(String path, String glob) {
    List<Object> values = PayloadPath.resolve(payload, path);
    if (PayloadPath.isAbsent(values)) {
      return false;
    }
    Pattern p = wildcardPattern(glob);
    for (Object v : values) {
      if (!(v instanceof String s && p.matcher(s).matches())) {
        return true;
      }
    }
    return false;
  }

  // ---------------------------------------------------------------------------------------------
  // Numeric matching
  // ---------------------------------------------------------------------------------------------

  /**
   * SNS {@code {"numeric": [">", 0, "<=", 150]}}: any numeric value satisfies every
   * (operator, bound) pair. Operators: {@code =, >, >=, <, <=}. Examples:
   *
   * <pre>
   *   numeric('data.amount', '>=', 10000)
   *   numeric('data.program.program_type_id', '>=', 1, '<=', 3)
   *   numeric('data.response_time_ms', '=', 0)
   * </pre>
   */
  public boolean numeric(String path, Object... operatorsAndBounds) {
    if (operatorsAndBounds.length == 0 || operatorsAndBounds.length % 2 != 0) {
      throw new IllegalArgumentException("numeric(path, op, value[, op, value]) expects operator/value pairs");
    }
    for (Object v : values(path)) {
      if (!(v instanceof Number n)) {
        continue;
      }
      BigDecimal value = toBigDecimal(n);
      boolean all = true;
      for (int i = 0; i < operatorsAndBounds.length && all; i += 2) {
        String op = String.valueOf(operatorsAndBounds[i]);
        Object boundObj = operatorsAndBounds[i + 1];
        if (!(boundObj instanceof Number boundNum)) {
          throw new IllegalArgumentException("numeric bound must be a number, got: " + boundObj);
        }
        int cmp = value.compareTo(toBigDecimal(boundNum));
        all = switch (op) {
          case "=" -> cmp == 0;
          case ">" -> cmp > 0;
          case ">=" -> cmp >= 0;
          case "<" -> cmp < 0;
          case "<=" -> cmp <= 0;
          default -> throw new IllegalArgumentException("unsupported numeric operator '" + op + "'");
        };
      }
      if (all) {
        return true;
      }
    }
    return false;
  }

  // ---------------------------------------------------------------------------------------------
  // IP address matching
  // ---------------------------------------------------------------------------------------------

  /** SNS {@code {"cidr": "10.0.0.0/24"}}: any string value is an IPv4/IPv6 address inside the block. */
  public boolean cidr(String path, String block) {
    Cidr cidr = CIDR_CACHE.computeIfAbsent(block, Cidr::parse);
    for (Object v : values(path)) {
      if (v instanceof String s && cidr.contains(s)) {
        return true;
      }
    }
    return false;
  }

  // ---------------------------------------------------------------------------------------------
  // helpers
  // ---------------------------------------------------------------------------------------------

  /** SpEL inline lists ({@code {'a','b'}}) arrive as a single Collection argument; flatten them. */
  private static List<Object> flatten(Object[] args) {
    List<Object> out = new ArrayList<>(args.length);
    for (Object a : args) {
      if (a instanceof Collection<?> c) {
        out.addAll(c);
      } else if (a instanceof Object[] arr) {
        out.addAll(List.of(arr));
      } else {
        out.add(a);
      }
    }
    return out;
  }

  /** Type-sensitive JSON equality: numbers by value, everything else by {@code equals}. */
  static boolean jsonEquals(Object value, Object candidate) {
    if (value == null || candidate == null) {
      return value == candidate;
    }
    if (value instanceof Number a && candidate instanceof Number b) {
      return toBigDecimal(a).compareTo(toBigDecimal(b)) == 0;
    }
    if (value instanceof Number || candidate instanceof Number) {
      return false; // "100" != 100, as in SNS
    }
    return value.equals(candidate);
  }

  static BigDecimal toBigDecimal(Number n) {
    if (n instanceof BigDecimal bd) {
      return bd;
    }
    if (n instanceof BigInteger bi) {
      return new BigDecimal(bi);
    }
    if (n instanceof Integer || n instanceof Long || n instanceof Short || n instanceof Byte) {
      return BigDecimal.valueOf(n.longValue());
    }
    return BigDecimal.valueOf(n.doubleValue());
  }

  private static Pattern wildcardPattern(String glob) {
    return WILDCARD_CACHE.computeIfAbsent(glob, g -> {
      StringBuilder regex = new StringBuilder();
      for (String part : g.split("\\*", -1)) {
        if (!regex.isEmpty()) {
          regex.append(".*");
        }
        regex.append(Pattern.quote(part));
      }
      return Pattern.compile(regex.toString(), Pattern.DOTALL);
    });
  }

  /** Minimal, allocation-free-at-match-time CIDR matcher for IPv4 and IPv6 literals (never does DNS). */
  record Cidr(byte[] network, int prefixLength) {

    static Cidr parse(String block) {
      int slash = block.indexOf('/');
      if (slash < 0) {
        throw new IllegalArgumentException("cidr block must look like 10.0.0.0/24, got: " + block);
      }
      byte[] net = parseIp(block.substring(0, slash));
      int len = Integer.parseInt(block.substring(slash + 1));
      if (net == null || len < 0 || len > net.length * 8) {
        throw new IllegalArgumentException("invalid cidr block: " + block);
      }
      return new Cidr(net, len);
    }

    boolean contains(String ip) {
      byte[] addr = parseIp(ip);
      if (addr == null || addr.length != network.length) {
        return false;
      }
      int full = prefixLength / 8;
      for (int i = 0; i < full; i++) {
        if (addr[i] != network[i]) {
          return false;
        }
      }
      int rem = prefixLength % 8;
      if (rem == 0) {
        return true;
      }
      int mask = (0xFF << (8 - rem)) & 0xFF;
      return (addr[full] & mask) == (network[full] & mask);
    }

    /** Parses a literal IPv4 / IPv6 address without ever triggering a DNS lookup. Returns null if invalid. */
    static byte[] parseIp(String s) {
      if (s == null || s.isEmpty()) {
        return null;
      }
      if (s.indexOf(':') < 0) {
        String[] parts = s.split("\\.", -1);
        if (parts.length != 4) {
          return null;
        }
        byte[] out = new byte[4];
        for (int i = 0; i < 4; i++) {
          if (parts[i].isEmpty() || parts[i].length() > 3 || !parts[i].chars().allMatch(Character::isDigit)) {
            return null;
          }
          int octet = Integer.parseInt(parts[i]);
          if (octet > 255) {
            return null;
          }
          out[i] = (byte) octet;
        }
        return out;
      }
      if (!s.toLowerCase(Locale.ROOT).chars().allMatch(c -> Character.digit(c, 16) >= 0 || c == ':' || c == '.')) {
        return null;
      }
      try {
        // A string made only of hex digits, ':' and '.' is always parsed as an IPv6 literal: no DNS.
        return java.net.InetAddress.getByName(s).getAddress();
      } catch (java.net.UnknownHostException e) {
        return null;
      }
    }
  }
}
