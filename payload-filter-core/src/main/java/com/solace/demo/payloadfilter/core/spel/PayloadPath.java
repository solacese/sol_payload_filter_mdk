package com.solace.demo.payloadfilter.core.spel;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Resolves dotted paths such as {@code data.metadata.corporate_metadata.earmark_id} against a JSON
 * object tree, using SNS / EventBridge <em>payload-based filtering</em> semantics.
 *
 * <ul>
 *   <li>Each path segment selects a key of a JSON object.
 *   <li>If an intermediate value is a JSON array, the remaining path is applied to <em>every</em>
 *       element, so {@code data.items.sku} collects the {@code sku} of every item.
 *   <li>If the final value is an array, its elements are returned individually (nested arrays are
 *       flattened). In SNS, a condition on an array field matches if <em>any</em> element matches.
 *   <li>A path that does not exist yields {@link #ABSENT}, which is different from a key that is
 *       present with a JSON {@code null} value. The difference matters for
 *       {@code exists: true / false}.
 * </ul>
 *
 * <p>Split paths are cached, since the same handful of paths is evaluated for every message.
 */
public final class PayloadPath {

  /** Marker for "the path does not exist in this message". */
  public static final List<Object> ABSENT = Collections.unmodifiableList(new ArrayList<>(0));

  private static final Map<String, String[]> SPLIT_CACHE = new ConcurrentHashMap<>();

  private PayloadPath() {}

  /**
   * Returns all leaf values selected by {@code path}, or {@link #ABSENT} (identity-comparable) if the
   * path does not exist. A present JSON {@code null} is returned as a {@code null} element.
   */
  public static List<Object> resolve(Map<String, Object> root, String path) {
    if (root == null || path == null) {
      return ABSENT;
    }
    String[] segments = SPLIT_CACHE.computeIfAbsent(path, p -> p.split("\\."));
    List<Object> out = new ArrayList<>(2);
    boolean found = walk(root, segments, 0, out);
    // An empty array has no values to match on, so it is treated as absent (EventBridge-compatible).
    return found && !out.isEmpty() ? out : ABSENT;
  }

  /** True when {@code values} is the {@link #ABSENT} marker. */
  public static boolean isAbsent(List<Object> values) {
    return values == ABSENT;
  }

  private static boolean walk(Object node, String[] segments, int index, List<Object> out) {
    if (index == segments.length) {
      addLeaf(node, out);
      return true;
    }
    if (node instanceof Map<?, ?> map) {
      String key = segments[index];
      if (!map.containsKey(key)) {
        return false;
      }
      return walk(map.get(key), segments, index + 1, out);
    }
    if (node instanceof List<?> list) {
      boolean any = false;
      for (Object element : list) {
        any |= walk(element, segments, index, out);
      }
      return any;
    }
    return false; // scalar reached before the end of the path
  }

  private static void addLeaf(Object leaf, List<Object> out) {
    if (leaf instanceof List<?> list) {
      for (Object element : list) {
        addLeaf(element, out);
      }
    } else {
      out.add(leaf);
    }
  }
}
