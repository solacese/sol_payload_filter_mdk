# 4. Configuration guide

All operator-facing configuration is YAML under [`config/`](../config). Nothing is hard-coded: the broker,
the topics, the queues and the filters can all be changed without rebuilding.

| File | Read by | Purpose |
|---|---|---|
| [`config/solace-broker.yml`](../config/solace-broker.yml) | MI + harness | Broker connection and JCSMP tuning |
| [`config/payload-filter-flows.yml`](../config/payload-filter-flows.yml) | MI + harness | Business flows: source topics, input queue, output topic, filter, consumer queues |
| [`config/application.yml`](../config/application.yml) | MI | Runtime settings: HTTP port, actuator, logging, stats interval. Imports the two files above |
| [`config/harness.yml`](../config/harness.yml) | harness | Load rate, duration, traffic mix, report folder. Imports the first two files |

Both applications must be started **from the project root** (the scripts in `scripts/` do this), because the
files are found through relative paths (`./config/...`).

## 4.1 Broker connection: `solace-broker.yml`

```yaml
solace:
  java:
    host: ${SOLACE_HOST:tcps://mmorenotest02.messaging.solace.cloud:55443}   # HostURI
    msg-vpn: ${SOLACE_MSG_VPN:mmoreno_test02}                                # MessageVPN
    client-username: ${SOLACE_USERNAME:solace-cloud-client}                  # Username
    client-password: ${SOLACE_PASSWORD:...}                                  # Password
    connect-retries: -1
    reconnect-retries: -1
    api-properties:
      pub_ack_window_size: 255
      "[client_channel_properties.ReceiveBuffer]": 4194304
      "[client_channel_properties.SendBuffer]": 4194304
```

* `${ENV:default}` means an environment variable overrides the value in the file.
  `set SOLACE_PASSWORD=...` (Windows) or `export SOLACE_PASSWORD=...` (Linux/macOS) avoids keeping secrets in files.
* Any value can also be overridden on the command line: `scripts\run-mi.cmd --solace.java.msg-vpn=other`.
* `tcps://` uses TLS. The JVM's default trust store already trusts the Solace Cloud certificates.
* **TCP buffers matter over a WAN.** JCSMP defaults to 64 KB socket buffers. All input flows of the MI
  share one connection, so 64 KB caps the MI's total ingress at about `64 KB ÷ RTT`. That was measured
  at ~1,450 msg/s to Solace Cloud. 4 MB removes the cap (see [05-performance.md](05-performance.md)).

## 4.2 Business flows: `payload-filter-flows.yml`

```yaml
payload-filter:
  defaults:
    input-queue-prefix: "pf.in."      # input queue name = prefix + flow id
    provision-input-queues: true      # MI creates its input queues + subscriptions at start-up
    on-error: DROP                    # DROP | PASS | FAIL for bodies that are not JSON
    add-flow-header: true             # pf_flow_id user property on republished messages
    publish-async: true               # MDK async workflow mode (needed for throughput)
    back-pressure-threshold: 2000     # max in-flight republishes per flow
    consumer-concurrency: 1           # consumers per input queue (>1 may reorder)

  flows:
    - id: banking-account-operations-purge          # unique; used in queue/workflow names and metrics
      owner: psm-banking                            # informational
      description: Account status changes to PURGE. # informational
      enabled: true                                 # default true
      source-topics:                                # Solace subscriptions feeding the input queue
        - "psm/accounts/status-changes/>"
      # input-queue: custom.queue.name               # optional override of prefix + id
      output-topic: "psm/filtered/psm-banking/account-operations-purge/v1"
      filter:
        spel: "payload.data?.new_status?.status == 'PURGE'"   # or sns-policy: | {...}
      consumer-queues:                              # SQS equivalents (used by the harness / provisioning)
        - "psm-banking.account-operations-purge"
        - "psm-audit.account-purges"
      # on-error: FAIL                               # optional per-flow override
      # consumer-concurrency: 4                      # optional per-flow override
```

### Validation at start-up (fail fast)

The MI refuses to start, with a message naming the flow, if:

* an `id` is missing, duplicated, or contains characters other than letters, digits, `.`, `_`, `-`;
* an enabled flow has no `source-topics` or no `output-topic`, or the output topic contains wildcards;
* a flow has both or neither of `filter.spel` / `filter.sns-policy`;
* an SNS policy is invalid JSON or uses an unsupported operator;
* a SpEL expression has a syntax error, calls an unknown operator, or does not return a boolean.

### What gets generated

For the flow at position `N` (counting disabled flows too, so indices stay stable):

```properties
solace.connector.workflows.N.enabled=true
solace.connector.workflows.N.name=<id>
solace.connector.workflows.N.input-bindings[0]=input-N
solace.connector.workflows.N.output-bindings[0]=output-N
solace.connector.workflows.N.transform.enabled=true
solace.connector.workflows.N.acknowledgment.publish-async=true
solace.connector.workflows.N.acknowledgment.back-pressure-threshold=2000
spring.cloud.stream.bindings.input-N.binder=solace
spring.cloud.stream.bindings.input-N.destination=pf.in.<id>
spring.cloud.stream.bindings.input-N.group=<id>
spring.cloud.stream.bindings.input-N.consumer.concurrency=1
spring.cloud.stream.solace.bindings.input-N.consumer.provision-durable-queue=true
spring.cloud.stream.solace.bindings.input-N.consumer.queue-additional-subscriptions=<source-topics>
spring.cloud.stream.bindings.output-N.binder=solace
spring.cloud.stream.bindings.output-N.destination=<output-topic>
```

These are the **lowest-precedence** properties, so any of them can be overridden explicitly, for example to
tune a single busy flow:

```yaml
spring.cloud.stream.bindings.input-0.consumer.concurrency: 4
```

Set `logging.level.com.solace.demo.payloadfilter.mi.bootstrap=DEBUG` to log every generated property.

## 4.3 Micro-integration runtime: `application.yml`

| Property | Default | Meaning |
|---|---|---|
| `server.port` | `8090` | Actuator HTTP port |
| `solace.connector.security.enabled` | `false` (demo) | MDK actuator security. Enable for real deployments |
| `payload-filter.runtime.stats-log-interval` | `10s` | Per-flow statistics log line; `0s` disables it |
| `logging.level.payload-filter.decisions` | `INFO` | `DEBUG` logs one MATCH / NO MATCH line per message per flow |
| `management.endpoints.web.exposure.include` | MDK set + `payloadfilters` | Exposed actuator endpoints |

Everything the MDK framework supports can also be set here (e.g. workflow retry, DMQ, leader election
for active/standby). See the
[MDK development guide](https://github.com/SolaceProducts/solace-micro-integration-mdk).

## 4.4 Harness: `harness.yml`

| Property | Default | Meaning |
|---|---|---|
| `harness.mode` | `load` | `validate`, `provision`, `samples`, `load`, `cleanup` (scripts pass it as first argument) |
| `harness.load.rate` | `1000` | Target publish rate on the source topics (msg/s, all topics together) |
| `harness.load.duration` | `60s` | Publishing time |
| `harness.load.drain-timeout` | `60s` | Max wait for all expected deliveries after publishing stops |
| `harness.load.invalid-json-ratio` | `0.001` | Share of deliberately non-JSON messages (exercises `on-error`) |
| `harness.load.min-rate-ratio` | `0.97` | Minimum achieved/target rate for PASS |
| `harness.message-type` | `TEXT` | `TEXT` or `BYTES` Solace messages |
| `harness.seed` | `20261130` | Event generator seed (same seed = same traffic) |
| `harness.traffic-mix.*` | see file | Relative weight per source event type |
| `harness.mi-actuator-url` | `http://localhost:8090/actuator` | Used to include MI counters in the report |
| `harness.include-input-queues` | `false` | Also provision/delete the MI input queues |
| `harness.report-dir` | `./reports` | Markdown reports |

## 4.5 Common changes

| I want to… | Change |
|---|---|
| Add a filter for a new consumer | Append a flow to `payload-filter-flows.yml`, run `harness validate`, restart the MI, create the consumer queue (`harness provision` or ops) |
| Change a filter | Edit `filter.spel` / `filter.sns-policy`, restart the MI. Publishers and the consumer queue are untouched |
| Add a second consumer of the same filtered stream | Add the queue to `consumer-queues` (or just subscribe any queue to `output-topic`). No MI change needed |
| Temporarily stop a flow | `enabled: false` (its input queue keeps buffering until the flow is re-enabled, if the queue still exists) |
| Point everything at another broker | Edit `solace-broker.yml` or set `SOLACE_*` environment variables |
| Let operations own the queues | `provision-input-queues: false`, then pre-create the `pf.in.*` queues with their source-topic subscriptions |
