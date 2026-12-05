# Solace Payload Filter Micro-Integration
### SNS → SQS payload-based message filtering, on Solace, with the Micro-Integration Development Kit and SpEL

This demo shows how a **Spring Boot micro-integration built with the
[Solace Micro-Integration Development Kit (MDK)](https://github.com/SolaceProducts/solace-micro-integration-mdk)**
and **Spring Expression Language (SpEL)** reproduces Amazon SNS/SQS *payload-based filtering*. On AWS, an SQS
queue subscribes to an SNS topic and declares, with a filter policy on the **message body**, which messages
it wants.

```
 Publisher (unchanged) ─▶ source topic ─┬─▶ pf.in.<flow A> ─▶ [MDK workflow + SpEL filter] ─▶ filtered topic A ─▶ consumer queue(s) A
                                        ├─▶ pf.in.<flow B> ─▶ [MDK workflow + SpEL filter] ─▶ filtered topic B ─▶ consumer queue(s) B
                                        └─▶ ...
```

* **Publishers are not touched and know nothing about the filters.** They keep publishing their normal JSON to
  their normal topic, without adding filtering attributes to topic levels or headers.
* Each **business flow** (the equivalent of one SNS subscription with a filter policy) is a few lines of YAML.
  The filter is either an **SNS filter policy pasted verbatim** (compiled to SpEL at start-up) or a **SpEL
  expression**. Nested fields, `prefix`, `anything-but`, `exists`, `numeric` ranges, `$or`, and more are supported.
* The MI republishes matching events to a **filtered topic** that one or more queues subscribe to. Consumers
  only receive the events they asked for.
* **Adding or changing a filter is a consumer-side configuration change.**

The included **test harness** publishes **1,000 msg/s** of realistic PSM traffic through Solace Cloud. It
verifies every single delivery (zero missing, unexpected or duplicate) and reports latency.

---

## Quick start

Prerequisites: JDK 17+ (tested with 21), Maven 3.9+, network access to the broker in `config/solace-broker.yml`.

```bat
:: 1. build everything and run the unit tests
scripts\build.cmd

:: 2. terminal 1: start the micro-integration (creates its input queues, prints the flow table)
scripts\run-mi.cmd

:: 3. terminal 2: test harness
:: offline: compile all filters, show the expected match rate per flow
scripts\harness.cmd validate
:: 16 curated events, each explained: which queues got it and why
scripts\harness.cmd samples
:: 1,000 msg/s for 60 s, exact verification + latency report in reports\
scripts\harness.cmd load
:: delete the consumer queues
scripts\harness.cmd cleanup
```

(Linux/macOS: use the `.sh` scripts.) Then look at the MI:

* `http://localhost:8090/actuator/payloadfilters`: flows, effective SpEL, live matched / filtered-out / error counters
* `http://localhost:8090/actuator/workflows`: one running MDK workflow per business flow
* `http://localhost:8090/actuator/health`: broker connection and binding health

## Results (Solace Cloud, laptop over the internet)

| 1,000 msg/s for 60 s | |
|---|---|
| Published | 59,992 msg at 999.7 msg/s, 0 NACKs |
| MI ingress (broker fan-out to 11 flows) | 2,520 msg/s |
| Delivered to 12 consumer queues | **27,600 / 27,600: 0 missing, 0 unexpected, 0 duplicates** |
| MI `matched` counters vs harness oracle | identical for all 11 flows |
| Backlog when publishing stopped | 0.0 s |
| End-to-end latency (4 WAN crossings) | p50 138 ms, p99 0.9 s |
| Filter cost | ≈ 5 µs/msg in isolation (~217k msg/s/core), 13 to 28 µs in the MI |

A 2,000 msg/s run also delivered every message exactly, which marks where a single instance saturates over
a WAN link. See [docs/05-performance.md](docs/05-performance.md), including the one tuning that mattered
(TCP socket buffers).

## The PSM examples

Flows from the brief, in [`config/payload-filter-flows.yml`](config/payload-filter-flows.yml):

| Team | Flow | Filter |
|---|---|---|
| psm-cashmgt | `cashmgt-earmark-cash-out` | the earmark SNS policy from the brief, **verbatim** (`exists` on `data.metadata.corporate_metadata.earmark_id`) |
| psm-cashmgt | `cashmgt-declined-cash-out` | SpEL `anythingBut('data.response_code', '00')` |
| psm-banking | `banking-interest-bearing-account-authorization-registration` | `data.processing_code = 110300` and `data.category = AUTHORIZATION` |
| psm-banking | `banking-account-operations-purge` | `payload.data?.new_status?.status == 'PURGE'`, fanned out to 2 queues |
| psm-creditcycle | `creditcycle-credit-statement-transactions` | `is_credit` / `statement_post` booleans, `origin` anything-but MIGRATION |
| psm-creditcycle | `creditcycle-revolving-program-transactions` | `numeric('data.program.program_type_id', '>=', 1, '<=', 3)` |
| psm-corporate | `corporate-bank-available-balances` | Availables except `data.caller = NETWORK-TRANSACTIONS-API` |
| psm-corporate | `corporate-key-accounts-authorizations` | allow-list of 12 `org_id`s |
| psm-instantpay | `instantpay-fps-inbound-payments`, `instantpay-sepa-failures`, `instantpay-high-value-payments` | domain + event_type (`prefix`), and a 3-topic per-scheme threshold that SNS cannot express |

## How it works (one paragraph)

Each flow becomes one **MDK workflow**. Its *input binding* is a Solace queue `pf.in.<flow-id>` subscribed
to the flow's source topics (the broker makes one copy per flow, as SNS does per subscription). Its *output
binding* is the flow's filtered topic. A `FlowBindingsEnvironmentPostProcessor` generates the MDK/Spring
Cloud Stream properties from the short flow definition. The filter runs in an MDK
**`ProducerBindingMessageInterceptor`**:
* For a match, the message is published (with a `pf_flow_id` user property).
* For a non-match, the interceptor completes the MDK publish acknowledgement as successful and returns
  `null`. The input message is then ACKed and nothing is published.

Delivery is guaranteed (at-least-once) end to end, in MDK *async workflow* mode for throughput. Details:
[docs/01-architecture.md](docs/01-architecture.md).

## Documentation

| | |
|---|---|
| [docs/01-architecture.md](docs/01-architecture.md) | Design, MDK pipeline, how messages are dropped safely, why a producer interceptor |
| [docs/02-sns-sqs-mapping.md](docs/02-sns-sqs-mapping.md) | SNS/SQS ⇄ Solace concepts, the PSM examples, semantic differences |
| [docs/03-filter-reference.md](docs/03-filter-reference.md) | Every SNS operator and its SpEL form, semantics, worked examples |
| [docs/04-configuration.md](docs/04-configuration.md) | All YAML files and properties, generated bindings, common changes |
| [docs/05-performance.md](docs/05-performance.md) | Test harness, 1,000 msg/s results, tuning, scaling |
| [docs/06-operations.md](docs/06-operations.md) | Monitoring, delivery guarantees, HA, changing filters, hardening, troubleshooting |

## Project layout

```
config/                              broker, flows, MI and harness YAML (all parametrisable)
payload-filter-core/                 SpEL filter engine + SNS-policy→SpEL compiler + flow model (unit-tested)
payload-filter-micro-integration/    the MDK micro-integration (Spring Boot 4, Spring Cloud Stream, Solace binder)
payload-filter-test-harness/         provisioning, samples, 1,000 msg/s load test with exact verification
scripts/                             build / run-mi / harness (.cmd + .sh)
docs/                                documentation + sample load-test reports (docs/results)
```

> **Security note:** for convenience, `config/solace-broker.yml` contains the demo broker password. In real
> use, remove it and supply `SOLACE_PASSWORD` (and the other `SOLACE_*` variables) from a secret store.
