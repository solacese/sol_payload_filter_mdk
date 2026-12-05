# 6. Operations guide

## 6.1 Monitoring

| Endpoint (port 8090) | What it shows |
|---|---|
| `GET /actuator/payloadfilters` | Every flow: topology (source topics, input queue, output topic, consumer queues), the effective SpEL, the original SNS policy, and live counters (`evaluated`, `matched`, `filteredOut`, `errors`, `meanEvaluationMicros`) |
| `GET /actuator/payloadfilters/{flowId}` | One flow |
| `GET /actuator/workflows` | MDK workflow states (`running`, `stopped`, …). One workflow per flow |
| `GET /actuator/health` | Broker connection and every input binding's flow health (`UP`/`DOWN`/`RECONNECTING`) |
| `GET /actuator/metrics/payload.filter.messages?tag=flow:<id>&tag=result:filtered_out` | Micrometer counter per flow and result (`matched`, `filtered_out`, `error`) |
| `GET /actuator/metrics`, `/actuator/bindings` | Standard MDK / Spring Cloud Stream metrics and bindings |

The MI also logs one statistics line per flow every `payload-filter.runtime.stats-log-interval`:

```
payload-filter stats:
  cashmgt-earmark-cash-out        in=24,011 (400/s) matched=1,222 filtered=22,764 errors=25 eval=14.5us
  ...
  TOTAL input rate across flows: 2520 msg/s
```

On the broker side, watch the **input queues** `pf.in.*`. A growing backlog means the MI is not keeping up
(scale out, raise `consumer-concurrency`, or check network throughput). Also watch the **consumer queues**:
a backlog there is the consuming team's own lag, which is unaffected by the MI.

To export metrics to Prometheus, Datadog and so on, add the matching Micrometer registry dependency and enable
it. The MDK disables exporters by default (`management.defaults.metrics.export.enabled=false`).

## 6.2 Delivery guarantees

* **At-least-once, end to end.** Input messages are ACKed only after the republished copy is confirmed by
  the broker (async workflow), or immediately when the filter drops them. A crash between the two causes a
  redelivery, so consumers should be idempotent, as with SQS standard queues.
* **Ordering** is preserved per flow with `consumer-concurrency: 1`. With more than 1, or with several MI
  instances on the same non-exclusive queue, ordering is not guaranteed. Use exclusive queues with
  active/standby MIs if strict order matters.
* **Poison messages**: with `on-error: DROP` (the default, SNS-compatible), bodies that are not JSON are
  counted and dropped. With `FAIL`, they are NACKed and redelivered until the queue's max-redelivery count
  sends them to the DMQ. Configure `max-redelivery` and a DMQ on the input queues for this, or enable the MDK's
  workflow `dead-message-queue`.

## 6.3 High availability and scaling

* Run **two or more MI instances** with the same configuration. Input queues are non-exclusive, so the broker
  load-balances messages across instances. Alternatively, use the MDK's leader election
  (`solace.connector.management.leader-election.mode: active_standby`) with exclusive queues for strict
  ordering.
* **Partition by team**: run one MI deployment per consuming team (each with its own
  `payload-filter-flows.yml`). This mirrors team ownership of SNS subscriptions and isolates deployments.
* **Pre-filter with topics**: if producers' topics carry useful levels (e.g. `psm/instantpay/fps/...`),
  subscribe input queues narrowly, so the MI only receives relevant traffic.

## 6.4 Changing filters safely

1. Edit `config/payload-filter-flows.yml`.
2. `scripts\harness.cmd validate`: compiles all filters offline and shows the expected match rates.
3. Roll the MI (restart instance by instance when running several). Messages accumulate in the input queues
   during a restart and are processed when it comes back, so nothing is lost.
4. `scripts\harness.cmd samples` against a non-production broker as a smoke test.

Renaming a flow `id` changes its input queue name (`pf.in.<id>`). The old queue keeps its subscriptions until
it is deleted, so delete it after draining (`harness cleanup --harness.include-input-queues=true` removes all
of them in the demo).

## 6.5 Production hardening checklist

- [ ] Secrets: remove the password from `solace-broker.yml`; inject `SOLACE_PASSWORD` from a secret store
      (or use client certificates / OAuth, which the Solace binder supports).
- [ ] `solace.connector.security.enabled: true` and actuator users; remove `management.endpoint.env.show-values: ALWAYS`.
- [ ] Pre-provision queues (`provision-input-queues: false`) with quota, max-redelivery, DMQ and TTL policies.
- [ ] Dedicated client-username / ACL profile for the MI: subscribe to the source topics, publish to `psm/filtered/>`.
- [ ] Two or more MI instances; health checks on `/actuator/health`.
- [ ] Metrics exporter and alerts on input-queue depth and the `payload.filter.messages{result=error}` rate.
- [ ] Container image: the MDK build parent supports Jib / Spring Boot buildpacks.

## 6.6 Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| MI fails at start-up with `Invalid payload-filter configuration` | The message lists each offending flow and field |
| `unknown filter operator 'xyz()'` | Typo in a SpEL operator; the message lists the valid ones |
| `No business flows configured` warning | The MI was not started from the project root, so `./config/application.yml` was not found. Use `scripts\run-mi.cmd` |
| Workflow not `running`, binding health `DOWN` with a permission error | The client-username cannot create queues: pre-create `pf.in.*` and set `provision-input-queues: false` |
| Input queue backlog grows at high rates | Network-bound: check the TCP buffers in `solace-broker.yml`, then scale out (more instances or `consumer-concurrency`) |
| Consumer receives nothing | Is the consumer queue subscribed to the flow's `output-topic`? (`harness provision`). Do messages match? Check `/actuator/payloadfilters` counters |
| Everything filtered out unexpectedly | Type mismatch (`"110300"` vs `110300`), or `anything-but` on a missing key. Run `harness validate` and check the SpEL in the log |
| See each decision | `--logging.level.payload-filter.decisions=DEBUG` (low rates only) |
