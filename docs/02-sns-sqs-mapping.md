# 2. Mapping SNS / SQS concepts to Solace

| AWS concept | Solace equivalent in this demo | Notes |
|---|---|---|
| SNS topic (`PlatformAuthorizations`) | Solace topic `psm/payments/platform-authorizations/v1` | Hierarchical topics; consumers subscribe with wildcards (`psm/payments/platform-authorizations/>`). |
| Publishing to SNS | Publishing a persistent message to the topic | Unchanged JSON body. No filtering attributes, no special headers. |
| SNS subscription | **Business flow** (`payload-filter.flows[*]`) = 1 MDK workflow | Each flow has its own input queue, so flows are isolated like SNS subscriptions. |
| Subscription filter policy, `FilterPolicyScope: MessageBody` | `filter.sns-policy` (verbatim JSON) **or** `filter.spel` | The SNS JSON is compiled to SpEL at start-up. |
| Filter policy evaluation by SNS | SpEL evaluation in `PayloadFilterProducerInterceptor` | Same semantics; see [03-filter-reference.md](03-filter-reference.md). |
| Delivery to the SQS queue | Republish to the flow's **output topic** → topic subscription on the consumer queue | Any number of queues can subscribe (fan-out). |
| SQS queue | Solace durable **queue** (e.g. `psm-cashmgt.earmark-cash-out`) | Guaranteed delivery, client ACK, redelivery, DMQ. |
| SQS consumer (polling) | Solace flow receiver (push, client ACK) | Lower latency than polling; no empty receives. |
| SQS dead-letter queue / redrive | Queue `max-redelivery` + DMQ, MDK DMQ binding | See [06-operations.md](06-operations.md). |
| Changing a filter policy (≈ 15 min to take effect on AWS) | Edit `payload-filter-flows.yml` + restart the MI (seconds) | Publishers and consumers untouched. |
| CloudWatch `NumberOfNotificationsFilteredOut-MessageBody` | `payload.filter.messages{result=filtered_out}` metric and `/actuator/payloadfilters` | Also `matched` and `error` per flow. |

## 2.1 The PSM examples from the brief

| Team / production scale | AWS filter (as described) | Demo flow | Style |
|---|---|---|---|
| **psm-cashmgt**: 8 filters, all on PlatformAuthorizations, nested `data.*` fields | earmark flow: approved CASH_OUT authorizations with `data.metadata.corporate_metadata.earmark_id` present | `cashmgt-earmark-cash-out` | SNS policy, **verbatim** |
| | (illustrative) declined cash-outs | `cashmgt-declined-cash-out` | SpEL, `anythingBut` |
| **psm-banking**: 22 filters on 10 topics | InterestBearingAccountAuthorizationRegistration: `data.processing_code = 110300` and `data.category = AUTHORIZATION` | `banking-interest-bearing-account-authorization-registration` | SNS policy |
| | AccountOperationsPurge: `data.new_status.status = PURGE` | `banking-account-operations-purge` (+ fan-out to `psm-audit.account-purges`) | SpEL property navigation |
| **psm-creditcycle**: 16 filters on 9 topics | Transactions consumers: `data.transaction_type.is_credit`, `data.transaction_type.statement_post`, `data.origin` anything-but MIGRATION | `creditcycle-credit-statement-transactions` | SNS policy (booleans + anything-but) |
| | `data.program.program_type_id` | `creditcycle-revolving-program-transactions` | SpEL, `numeric` range |
| **psm-corporate**: 22 filters on 14 topics, 17 restricted to 10+ org_ids | BankAvailableBalances: Availables except `data.caller = NETWORK-TRANSACTIONS-API` | `corporate-bank-available-balances` | SNS policy, anything-but |
| | org_id allow-list | `corporate-key-accounts-authorizations` | SNS policy, 12 org_ids |
| **psm-instantpay**: 31 filters, mostly domain + event_type on BACS/FPS/SEPA | domain + event_type | `instantpay-fps-inbound-payments`, `instantpay-sepa-failures` | SpEL `prefix` / SNS policy |
| | (illustrative) per-scheme high-value threshold across 3 topics | `instantpay-high-value-payments` | SpEL. Cannot be expressed as a single SNS policy. |

Moving the production estate (≈ 99 filters) is mechanical. Each existing SNS subscription becomes one
entry in `payload-filter-flows.yml`, with its filter policy pasted unchanged into `sns-policy`.

## 2.2 Semantics: what is identical, what differs

**Identical to SNS (MessageBody scope)**

* AND between keys, OR between the values of one key, nested objects → nested paths, `$or`.
* Exact match on strings, numbers, booleans and `null`. Matching is type-sensitive: `"110300"` ≠ `110300`.
* `anything-but` (list / scalar / `prefix` / `suffix` / `wildcard`), `prefix`, `suffix`,
  `equals-ignore-case`, `wildcard`, `numeric` (`=`, `<`, `<=`, `>`, `>=`, ranges), `exists`, `cidr`.
* Arrays in the body: a condition matches if any element matches. For `anything-but`, it matches if any
  element is not excluded (the AWS-documented behaviour).
* Missing keys never match, except under `exists: false`.
* A body that is not valid JSON does not match any payload-based policy (`on-error: DROP`, the default).

**Different, and better suited to an event-mesh platform**

| Topic | SNS | Solace + Payload Filter MI |
|---|---|---|
| Expressiveness | Policy JSON only; limits on keys and combinations (e.g. 150 value combinations) | SpEL as well: cross-field comparisons (`value('data.amount') > value('data.limit')`), arithmetic, any boolean logic |
| Policy size limits | 256 KB, 5 levels of nesting, … | No artificial limits |
| Change latency | Up to 15 minutes (eventual consistency) | Effective as soon as the MI restarts (seconds) |
| Visibility | CloudWatch counters | Per-flow counters, effective SpEL, topology at `/actuator/payloadfilters`; MDK health, workflows and metrics endpoints |
| Delivery model | SQS polling | Push to consumers, client ACK, flow control |
| Hybrid / multi-cloud | AWS only | Any Solace broker: software, appliance, or Solace Cloud on any cloud |

**Trade-off to be aware of.** SNS evaluates filters inside the service. Here, each flow's input queue
receives a copy of every event on its source topics, and the MI discards the non-matching ones. Broker
fan-out is very cheap, but traffic does go broker → MI → broker. Use topic subscriptions to pre-filter
whatever *is* in the topic (e.g. `psm/instantpay/fps/>`), so the MI only receives relevant traffic.
[05-performance.md](05-performance.md) quantifies the load.
