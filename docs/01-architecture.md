# 1. Architecture

This document explains how the **Payload Filter Micro-Integration** reproduces Amazon SNS → SQS
*payload-based message filtering* on a Solace event broker. It is built with the
[Solace Micro-Integration Development Kit (MDK)](https://github.com/SolaceProducts/solace-micro-integration-mdk).

---

## 1.1 The problem

On AWS, the PSM platform works like this:

```
 psm-payments ──publish──▶ SNS topic "PlatformAuthorizations"
                               │
                               ├── subscription + FilterPolicy (MessageBody) ──▶ SQS  psm-cashmgt-earmark
                               ├── subscription + FilterPolicy (MessageBody) ──▶ SQS  psm-banking-ibaar
                               └── subscription + FilterPolicy (MessageBody) ──▶ SQS  psm-corporate-...
```

* The **producer** publishes one JSON document per event to its SNS topic. It does not know who consumes
  it or what they filter on.
* Each **consumer team** subscribes its own SQS queue to the topic and attaches a **filter policy** that
  inspects the **JSON body**, including nested fields such as
  `data.metadata.corporate_metadata.earmark_id`, using operators like `prefix`, `anything-but`, `exists` and
  `numeric`.
* Adding or changing a filter is a consumer-side configuration change. The publisher is never touched.

Solace routes on **topics**. Topic subscriptions (with `*` and `>` wildcards) are extremely fast. They
can only filter on what is in the topic string, though, and here the publishers do not (and should not) put
the consumers' filtering attributes into topic levels or headers. To get filtering on the message body,
something has to look inside the payload.

## 1.2 The solution in one picture

```
                                   SOLACE EVENT BROKER (mmoreno_test02)
 ┌──────────────┐                ┌──────────────────────────────────────────────────────────────────────────┐
 │ psm-payments │  publish       │  topic psm/payments/platform-authorizations/v1                           │
 │ (unchanged)  │───────────────▶│      │  topic-to-queue subscriptions (broker fan-out, one copy per flow) │
 └──────────────┘                │      ├──────────────▶ queue pf.in.cashmgt-earmark-cash-out ─────┐        │
                                 │      ├──────────────▶ queue pf.in.cashmgt-declined-cash-out ────┤        │
                                 │      ├──────────────▶ queue pf.in.banking-interest-bearing-... ─┤        │
                                 │      └──────────────▶ queue pf.in.corporate-key-accounts-... ───┤        │
                                 │                                                                 │        │
                                 │                 ┌───────────────────────────────────────────────┼──────┐ │
                                 │                 │  PAYLOAD FILTER MICRO-INTEGRATION (MDK app)   ▼      │ │
                                 │                 │  workflow 0: input-0 ─▶ [SpEL filter] ─▶ output-0    │ │
                                 │                 │  workflow 1: input-1 ─▶ [SpEL filter] ─▶ output-1    │ │
                                 │                 │  ...           match → republish   / no match → ACK │ │
                                 │                 └───────────────────────────────────────────────┬──────┘ │
                                 │                                                                 │        │
                                 │  topic psm/filtered/psm-cashmgt/earmark-cash-out/v1 ◀───────────┘        │
                                 │      └──(subscription)──▶ queue psm-cashmgt.earmark-cash-out ───────────────────▶ psm-cashmgt
                                 │  topic psm/filtered/psm-banking/account-operations-purge/v1                │
                                 │      ├──(subscription)──▶ queue psm-banking.account-operations-purge ────────────▶ psm-banking
                                 │      └──(subscription)──▶ queue psm-audit.account-purges ───────────────────────▶ psm-audit
                                 └──────────────────────────────────────────────────────────────────────────┘
```

**Business flow** = one SNS subscription with a filter policy. Each business flow is:

| Element | What it is | Created by |
|---|---|---|
| **Input queue** `pf.in.<flow-id>` | Durable queue with topic subscriptions to the flow's `source-topics` | The MI at start-up (`provision-input-queues: true`), or ops |
| **MDK workflow** | `input-N` (Solace consumer binding) → filter → `output-N` (Solace producer binding) | Generated from the flow definition |
| **Filter** | SpEL expression, or an SNS filter policy compiled to SpEL | `config/payload-filter-flows.yml` |
| **Output topic** | Topic that receives only the matching events | The MI publishes to it |
| **Consumer queues** | SQS equivalents subscribed to the output topic (one or many) | Harness `provision` mode, or ops |

## 1.3 Why one queue + one workflow per flow?

This mirrors SNS semantics exactly and keeps flows independent:

* **Isolation.** A slow consumer team, a backlog, or a misbehaving filter in one flow never delays
  another flow. Each flow has its own queue, its own MDK workflow, and its own acknowledgements, which is
  how separate SNS subscriptions behave.
* **Guaranteed delivery end to end.** Every hop is a persistent message on a durable queue. The MI ACKs
  an input message only after the broker has confirmed the republished copy (or after deciding to drop it),
  so a crash or restart never loses or skips a message (at-least-once).
* **Fan-out is done by the broker,** in hardware-speed topic matching, not by application code.
* **Horizontal scaling.** Input queues are non-exclusive, so more MI instances (or higher
  `consumer-concurrency`) can share the load. Flows can also be split across several MI deployments by team.

## 1.4 Inside the micro-integration

The MI is a standard MDK micro-integration (Spring Boot 4, Spring Cloud Stream, Solace binder on both
sides). It adds only three small components to the framework:

```
 config/payload-filter-flows.yml
            │
            ▼
 ┌───────────────────────────────────────────┐   start-up
 │ FlowBindingsEnvironmentPostProcessor      │   expands every flow into ~15 standard properties:
 │  (bootstrap)                              │   solace.connector.workflows.N.*, spring.cloud.stream.bindings.input-N/output-N.*,
 └───────────────────────────────────────────┘   spring.cloud.stream.solace.bindings.input-N.consumer.* (queue + subscriptions)
            │
            ▼
 ┌───────────────────────────────────────────┐   start-up
 │ PayloadFilterRegistry                     │   compiles every filter (SNS policy → SpEL → parsed expression),
 │                                           │   validates it (unknown operators fail fast), logs the flow table
 └───────────────────────────────────────────┘
            │
            ▼
 ┌───────────────────────────────────────────┐   runtime, per message, inside the MDK pipeline
 │ PayloadFilterProducerInterceptor          │   MDK ProducerBindingMessageInterceptor on output-N:
 │  (via PayloadFilterProducerInterceptor-   │     parse JSON → evaluate SpEL →
 │   Factory, an MDK extension point)        │       match:    return message (+ pf_flow_id header) → published
 └───────────────────────────────────────────┘       no match: complete publish-ACK as success, return null → not published
```

### 1.4.1 The MDK message pipeline

For each message the MDK framework runs:

```
 Solace consumer binding (input-N)
   → InputProxyMessageChannel             (stores the consumer ACK callback)
   → BasicMessagePipe                     (MDK transforms; here pass-through: no expressions configured)
   → AsyncOutputSendingMessageHandler     (creates the publish-ACK future, header solace_scst_confirmCorrelation)
   → output channel interceptors          ← PayloadFilterProducerInterceptor runs HERE
   → Solace producer binding (output-N)   (async publish; broker confirmation completes the future)
   → future completes → MDK ACKs the input message on input-N
```

### 1.4.2 How a message is dropped safely

The MDK has no built-in "filter" step: every message consumed by a workflow is sent to its output.
This demo uses two documented framework behaviours to drop messages without breaking the
acknowledgement chain:

1. **Returning `null` from a producer interceptor stops the send.** Spring Integration's
   `AbstractMessageChannel.send()` returns `false` and the producer binding never sees the message. The MDK
   output senders ignore that return value.
2. **The publish acknowledgement is completed as "success" by the filter.** Before calling the output
   channel, the MDK attaches the ACK handle (`CorrelationData` in header `solace_scst_confirmCorrelation`
   for Solace producers, or the generic `PublishAcknowledgmentCallback` header). The interceptor completes it,
   so the framework immediately ACKs the input message. Without this step, async mode would wait for a
   broker confirmation that never comes, and sync mode would block until the publish timeout.

The result is exactly what SNS does for a subscription whose policy does not match. The message is consumed
from that flow's queue and not delivered, and nothing is redelivered or lost. This is covered by
`PayloadFilterProducerInterceptorTest` and verified end to end by the load test, which reports zero
missing, unexpected and duplicate deliveries.

### 1.4.3 Why the filter runs in a *producer* interceptor

| Option | Verdict |
|---|---|
| MDK SpEL **transforms** | Map source → target fields but cannot drop a message. |
| **Consumer** interceptor (`ConsumerBindingMessageInterceptor`) | Its result is always re-wrapped and forwarded; it cannot return null. |
| **Producer** interceptor (`ProducerBindingMessageInterceptor`) | Can stop the send, and sees the publish-ACK handle it must resolve. ✔ |
| Separate Spring Cloud Function processor | Bypasses the MDK workflow engine (ACK bridging, health, metrics, management). |

### 1.4.4 Async workflow mode (throughput)

The workflow is configured with `acknowledgment.publish-async: true`. Combined with the Solace consumer
(`CLIENT_ACK_BY_CALLBACK_HEADER`) and producer (`ASYNC_BY_CALLBACK_HEADER`) capabilities, the MDK uses its
**asynchronous workflow mode**. It does not block on each broker confirmation: up to
`back-pressure-threshold` publishes are in flight per flow, and each input message is ACKed when its
republish is confirmed. Over a WAN link to Solace Cloud (tens of milliseconds round trip), this is the
difference between tens of messages per second (sync mode) and thousands.

## 1.5 Module layout

```
sol_payload_filter_mdk/
├── config/                              ← everything an operator edits
│   ├── solace-broker.yml                  broker connection (shared by MI and harness)
│   ├── payload-filter-flows.yml           business flows: topics, queues, filters (shared)
│   ├── application.yml                    MI runtime settings (port, logging, publish window)
│   └── harness.yml                        test-harness settings (rate, duration, traffic mix)
├── payload-filter-core/                 ← pure Java library
│   ├── config/    FlowDefinition, FilterDefinition, PayloadFilterConfig (YAML model + validation)
│   ├── spel/      SpelPayloadFilter (restricted SpEL), FilterMessage (SNS operators), PayloadPath
│   ├── sns/       SnsFilterPolicyCompiler (SNS FilterPolicy JSON → SpEL)
│   └── topic/     SolaceTopicMatcher (used by the harness oracle)
├── payload-filter-micro-integration/    ← the MDK micro-integration
│   ├── bootstrap/ FlowBindingsEnvironmentPostProcessor (flows → MDK workflows/bindings)
│   ├── interceptor/ PayloadFilterProducerInterceptor(+Factory), PayloadFilterRegistry, FlowRuntime
│   └── endpoint/  PayloadFiltersEndpoint (/actuator/payloadfilters)
├── payload-filter-test-harness/         ← provisioning, samples, 1,000 msg/s load test
├── scripts/                             ← build / run-mi / harness (.cmd and .sh)
└── docs/                                ← this documentation
```
