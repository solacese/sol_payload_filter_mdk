package com.solace.demo.payloadfilter.core.spel;

import com.solace.demo.payloadfilter.core.json.JsonPayloads;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.Expression;
import org.springframework.expression.ParseException;
import org.springframework.expression.spel.SpelCompilerMode;
import org.springframework.expression.spel.SpelEvaluationException;
import org.springframework.expression.spel.SpelMessage;
import org.springframework.expression.spel.SpelNode;
import org.springframework.expression.spel.SpelParserConfiguration;
import org.springframework.expression.spel.ast.CompoundExpression;
import org.springframework.expression.spel.ast.MethodReference;
import org.springframework.expression.spel.standard.SpelExpression;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.expression.spel.support.DataBindingPropertyAccessor;
import org.springframework.expression.spel.support.SimpleEvaluationContext;

/**
 * A compiled, thread-safe SpEL payload filter: one per business flow.
 *
 * <h2>Security model</h2>
 *
 * Expressions are evaluated with a {@link SimpleEvaluationContext}, Spring's restricted SpEL
 * profile intended for configuration-supplied expressions:
 *
 * <ul>
 *   <li>no type references ({@code T(java.lang.Runtime)}), no constructors ({@code new ...}),
 *       no bean references ({@code @bean});
 *   <li>read-only property access (writes and assignments are rejected);
 *   <li>method calls only on the {@link FilterMessage} root object and on the values it returns.
 * </ul>
 *
 * So a filter can only <em>look at</em> the message; it cannot execute arbitrary code, even if
 * the configuration file were tampered with.
 *
 * <h2>Performance</h2>
 *
 * The expression is parsed once at start-up. The context is immutable and shared, and each
 * evaluation allocates only one small {@link FilterMessage}. Typical cost is a few microseconds,
 * so a single core can evaluate hundreds of thousands of messages per second, far above the
 * 1,000 msg/s target. See {@code SpelPayloadFilterThroughputTest}.
 */
public final class SpelPayloadFilter {

  private static final SpelExpressionParser PARSER =
      new SpelExpressionParser(new SpelParserConfiguration(SpelCompilerMode.OFF, null));

  /** Shared restricted context; the root object is supplied per evaluation. */
  private static final EvaluationContext CONTEXT = SimpleEvaluationContext
      .forPropertyAccessors(new LenientMapAccessor(), DataBindingPropertyAccessor.forReadOnlyAccess())
      .withInstanceMethods()
      .build();

  private final String flowId;
  private final String expressionString;
  private final Expression expression;

  private SpelPayloadFilter(String flowId, String expressionString, Expression expression) {
    this.flowId = flowId;
    this.expressionString = expressionString;
    this.expression = expression;
  }

  /**
   * Parses and validates a SpEL filter.
   *
   * <p>Validation does a dry run against an empty message, so that mistakes such as misspelled
   * operator names ({@code anyof} instead of {@code anyOf}) or non-boolean expressions fail at
   * start-up and not on the first production message.
   *
   * @throws IllegalArgumentException if the expression is invalid
   */
  public static SpelPayloadFilter compile(String flowId, String spel) {
    String normalized = spel == null ? "" : spel.strip();
    if (normalized.isEmpty()) {
      throw new IllegalArgumentException("flow '" + flowId + "': SpEL filter is empty");
    }
    Expression expression;
    try {
      expression = PARSER.parseExpression(normalized);
    } catch (ParseException e) {
      throw new IllegalArgumentException("flow '" + flowId + "': SpEL syntax error: " + e.getMessage(), e);
    }
    SpelPayloadFilter filter = new SpelPayloadFilter(flowId, normalized, expression);
    filter.dryRun();
    return filter;
  }

  private void dryRun() {
    // 1) Static check: every method called on the root object must be a FilterMessage operator.
    //    This catches typos even inside branches that short-circuit during the dry run.
    if (expression instanceof SpelExpression spel) {
      checkRootMethodNames(spel.getAST(), false);
    }
    // 2) Dynamic check against an empty message: result type and argument validation.
    try {
      Object result = expression.getValue(CONTEXT, new FilterMessage(Map.of(), Map.of()));
      if (result != null && !(result instanceof Boolean)) {
        throw new IllegalArgumentException("flow '" + flowId + "': SpEL filter must return a boolean but returned "
            + result.getClass().getSimpleName() + " (" + result + ")");
      }
    } catch (SpelEvaluationException e) {
      SpelMessage code = e.getMessageCode();
      boolean badArguments = code == SpelMessage.EXCEPTION_DURING_METHOD_INVOCATION
          && e.getCause() instanceof IllegalArgumentException;
      if (code == SpelMessage.METHOD_NOT_FOUND || code == SpelMessage.TYPE_NOT_FOUND || badArguments) {
        throw new IllegalArgumentException("flow '" + flowId + "': invalid SpEL filter: " + e.getMessage(), e);
      }
      // Anything else (e.g. navigating into a null field of the empty test message) is acceptable:
      // it only reflects that the dry-run message is empty.
    }
  }

  /**
   * Walks the SpEL AST. A {@link MethodReference} that is not the 2nd+ element of a dotted
   * {@link CompoundExpression} is invoked on the root object, so it must be one of the public
   * {@link FilterMessage} methods.
   */
  private void checkRootMethodNames(SpelNode node, boolean calledOnPreviousValue) {
    if (node instanceof MethodReference ref && !calledOnPreviousValue && !ROOT_METHODS.contains(ref.getName())) {
      throw new IllegalArgumentException("flow '" + flowId + "': unknown filter operator '" + ref.getName()
          + "()'. Available operators: " + new TreeSet<>(ROOT_METHODS));
    }
    boolean compound = node instanceof CompoundExpression;
    for (int i = 0; i < node.getChildCount(); i++) {
      checkRootMethodNames(node.getChild(i), compound && i > 0);
    }
  }

  private static final Set<String> ROOT_METHODS = Arrays.stream(FilterMessage.class.getDeclaredMethods())
      .filter(m -> Modifier.isPublic(m.getModifiers()) && !Modifier.isStatic(m.getModifiers()))
      .map(Method::getName)
      .collect(Collectors.toUnmodifiableSet());

  /** Evaluates the filter against an already-parsed JSON body. */
  public boolean matches(Map<String, Object> jsonBody, Map<String, Object> headers) {
    Boolean result = expression.getValue(CONTEXT, new FilterMessage(jsonBody, headers), Boolean.class);
    return Boolean.TRUE.equals(result);
  }

  /**
   * Parses the raw payload ({@code byte[]}, {@code String} or {@code Map}) and evaluates the filter.
   *
   * @throws JsonPayloads.NotJsonObjectException if the payload is not a JSON object
   * @throws org.springframework.expression.EvaluationException if evaluation fails
   */
  public boolean matchesPayload(Object payload, Map<String, Object> headers) {
    return matches(JsonPayloads.toJsonObject(payload), headers);
  }

  public String getFlowId() {
    return flowId;
  }

  /** The effective SpEL expression (for SNS policies, the compiled form). */
  public String getExpressionString() {
    return expressionString;
  }

  @Override
  public String toString() {
    return "SpelPayloadFilter[" + flowId + ": " + expressionString + "]";
  }
}
