# 3. Filter reference (SNS operators ⇄ SpEL)

Every flow has **exactly one** of:

```yaml
filter:
  sns-policy: |          # an SNS FilterPolicy (MessageBody scope), pasted verbatim
    { "data": { "new_status": { "status": ["PURGE"] } } }
```

```yaml
filter:
  spel: "anyOf('data.new_status.status', 'PURGE')"   # a Spring Expression Language boolean expression
```

SNS policies are compiled to SpEL at start-up. The MI logs the result and shows it on
`/actuator/payloadfilters`, and the harness prints it with `scripts/harness.cmd validate`.

## 3.1 How SpEL filters are evaluated

* The **root object** of the expression is the message (`FilterMessage`). Operators are methods on it,
  so they are written without a prefix: `exists('data.x')`.
* Paths use dots for nested objects: `'data.metadata.corporate_metadata.earmark_id'`. If an
  intermediate field is an array, the rest of the path is applied to each element
  (`'data.items.sku'` collects every item's sku).
* The parsed body is also available for direct navigation: `payload.data?.new_status?.status == 'PURGE'`.
  Missing keys read as `null`, and `?.` is SpEL's null-safe navigator.
* Message headers / Solace user properties: `headers['my_property']`.
* Combine with `and`, `or`, `not` / `!`, parentheses, comparison operators (`==`, `!=`, `<`, `>`, `<=`, `>=`),
  arithmetic, and the ternary `?:`.
* Expressions run in a **restricted, read-only** SpEL context (`SimpleEvaluationContext`). Type references
  (`T(...)`), constructors (`new`), bean references and assignments are not available, so a filter can
  only read the message.
* At start-up every expression is parsed and validated: unknown operators (e.g. `anyof` instead of
  `anyOf`), syntax errors and non-boolean expressions stop the MI with a clear error.

## 3.2 Operator table

| SNS filter policy | SpEL | Matches when |
|---|---|---|
| `"k": ["a", "b"]` | `anyOf('k', 'a', 'b')` | any value of `k` equals one of the candidates |
| `"k": [100, 200.5]` | `anyOf('k', 100, 200.5)` | numeric equality (100 = 100.0); string `"100"` does not match |
| `"k": [true]` | `anyOf('k', true)` | boolean equality |
| `"k": [null]` | `anyOf('k', null)` | `k` is present with JSON `null` |
| `"k": [{"anything-but": ["a", "b"]}]` | `anythingBut('k', 'a', 'b')` | `k` present and some value is neither `a` nor `b` |
| `"k": [{"anything-but": "a"}]` | `anythingBut('k', 'a')` | same, single value |
| `"k": [{"anything-but": [100, 500]}]` | `anythingBut('k', 100, 500)` | numeric anything-but |
| `"k": [{"anything-but": {"prefix": "x"}}]` | `anythingButPrefix('k', 'x')` | present and some value does not start with `x` |
| `"k": [{"anything-but": {"suffix": "x"}}]` | `anythingButSuffix('k', 'x')` | present and some value does not end with `x` |
| `"k": [{"anything-but": {"wildcard": "*x"}}]` | `anythingButWildcard('k', '*x')` | present and some value does not match the glob |
| `"k": [{"prefix": "x"}]` | `prefix('k', 'x')` | some string value starts with `x` |
| `"k": [{"suffix": "x"}]` | `suffix('k', 'x')` | some string value ends with `x` |
| `"k": [{"equals-ignore-case": "x"}]` | `equalsIgnoreCase('k', 'x')` | case-insensitive string equality |
| `"k": [{"wildcard": "a*b"}]` | `wildcard('k', 'a*b')` | glob, `*` = any run of characters |
| `"k": [{"numeric": [">", 0, "<=", 150]}]` | `numeric('k', '>', 0, '<=', 150)` | some numeric value satisfies all bounds |
| `"k": [{"numeric": ["=", 300]}]` | `numeric('k', '=', 300)` | numeric equality |
| `"k": [{"exists": true}]` | `exists('k')` | `k` present (any value, including `null`) |
| `"k": [{"exists": false}]` | `absent('k')` | `k` not present |
| `"k": [{"cidr": "10.0.0.0/24"}]` | `cidr('k', '10.0.0.0/24')` | IPv4/IPv6 address inside the block |
| `"a": [...], "b": [...]` | `... and ...` | AND across keys |
| `"k": ["a", {"prefix": "x"}]` | `(anyOf('k','a') or prefix('k','x'))` | OR across values of one key |
| `{"data": {"k": [...]}}` | `'data.k'` | nested fields → dotted path |
| `"$or": [ {...}, {...} ]` | `(...) or (...)` | OR of sub-policies |

### Helpers (SpEL only)

| SpEL | Returns |
|---|---|
| `value('data.amount')` | first value at the path, or `null` |
| `values('data.items.sku')` | list of all values (arrays flattened), empty if absent |
| `payload` | the whole JSON body as a map (`payload.data?.org_id`) |
| `headers` | message headers / Solace user properties |

## 3.3 Semantics summary (same as SNS)

1. A **missing key never matches**, except with `exists: false` / `absent(...)`. In particular
   `anything-but` does **not** match a message without the key. Combine the two if you want that:
   `"origin": [{"anything-but": "MIGRATION"}, {"exists": false}]` → `(anythingBut('data.origin','MIGRATION') or absent('data.origin'))`.
2. **Arrays**: a condition on an array field matches if any element matches. `anything-but` matches if any
   element is not excluded (per the AWS documentation: `["rugby","baseball"]` matches
   `anything-but ["rugby","tennis"]`).
3. **Type-sensitive**: strings only match strings, numbers only match numbers.
4. An **empty array** has no values, so it is treated as absent.
5. A body that is **not a JSON object** never matches (handled by `on-error`, default `DROP`).

## 3.4 Worked examples

### psm-cashmgt earmark flow (from the brief)

```json
{
  "event_type": ["platform-authorization"],
  "data": {
    "category": ["AUTHORIZATION"],
    "operation": ["CASH_OUT"],
    "response_code": ["00"],
    "metadata": { "corporate_metadata": { "earmark_id": [{ "exists": true }] } }
  }
}
```

compiles to

```
anyOf('event_type', 'platform-authorization')
  and (anyOf('data.category', 'AUTHORIZATION') and anyOf('data.operation', 'CASH_OUT')
       and anyOf('data.response_code', '00') and exists('data.metadata.corporate_metadata.earmark_id'))
```

### psm-banking AccountOperationsPurge, three equivalent forms

```yaml
sns-policy: '{"data": {"new_status": {"status": ["PURGE"]}}}'
spel: "anyOf('data.new_status.status', 'PURGE')"
spel: "payload.data?.new_status?.status == 'PURGE'"
```

### psm-creditcycle: booleans + anything-but

```json
{ "data": { "transaction_type": { "is_credit": [true], "statement_post": [true] },
            "origin": [{ "anything-but": ["MIGRATION"] }] } }
```

### psm-corporate: org-id allow-list (17 of their filters look like this)

```yaml
spel: "anyOf('data.org_id', {'ORG-0001','ORG-0002','ORG-0003','ORG-0005','ORG-0008','ORG-0013'})"
```

SpEL inline lists `{...}` are accepted anywhere a list of values is expected.

### Beyond SNS (SpEL only)

```
# per-scheme threshold across several source topics
(anyOf('domain','FPS','BACS') and numeric('data.amount','>=',10000))
  or (anyOf('domain','SEPA') and numeric('data.amount','>=',15000))

# cross-field comparison
value('data.amount') > value('data.authorized_limit')

# header-based (Solace user property) combined with payload
headers['region'] == 'UK' and prefix('data.org_id', 'ORG-00')

# arithmetic
value('data.fee') * 100 / value('data.amount') > 2.5
```

## 3.5 Testing a filter before deploying it

1. Add or edit the flow in `config/payload-filter-flows.yml`.
2. `scripts/harness.cmd validate`: compiles every filter offline and shows the expected match rate on the
   generated traffic. An invalid filter fails here, before reaching the MI.
3. Add a unit test case next to the existing ones in `payload-filter-core/src/test/.../SnsSemanticsTest.java`
   if the filter uses unusual semantics.
4. Restart the MI and run `scripts/harness.cmd samples` / `load`.
