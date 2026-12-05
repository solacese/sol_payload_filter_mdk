# Payload Filter Micro-Integration: load test report

| | |
|---|---|
| Run id | `load-20261130-193123` |
| Date | 2026-11-30T19:33:19 |
| Broker | `solace-cloud-client@mmoreno_test02 on tcps://mmorenotest02.messaging.solace.cloud:55443` |
| Target rate | 1000 msg/s for 60 s |
| Message type | TEXT (persistent / guaranteed) |
| Business flows | 11 (= MDK workflows) |
| Consumer queues | 12 (SQS equivalents) |
| **Verdict** | **PASS** |

## Checks

- ✅ Publisher sustained 999.7 msg/s (target 1000, minimum 97%)
- ✅ Broker acknowledged 59,998 / 59,998 published messages (0 NACKs)
- ✅ Exact delivery: 27,606 expected, 27,606 delivered; missing 0, unexpected 0, duplicates 0
- ✅ Micro-integration kept up: backlog drained 47.7 s after publishing stopped (timeout 60 s)

## Throughput

| Stage | Messages | Rate (msg/s) |
|---|---:|---:|
| Published to source topics | 59,998 | 999.7 |
| Copies fanned out by the broker to MI input queues (MI ingress) | 151,261 | 2520.5 |
| Accepted by flow filters and republished (MI egress) | 26,399 | 439.9 |
| Delivered to consumer queues (incl. fan-out) | 27,606 | 460.0 |

Mean publisher ACK latency (publisher → broker → ACK): 113.3 ms

### Source traffic mix

| Source topic | Published |
|---|---:|
| `psm/transactions/transactions/v1` | 15,002 |
| `psm/payments/platform-authorizations/v1` | 24,011 |
| `psm/rules/availables/v1` | 8,991 |
| `psm/accounts/status-changes/v1` | 6,009 |
| `psm/instantpay/bacs/v1` | 1,757 |
| `psm/instantpay/sepa/v1` | 1,766 |
| `psm/instantpay/fps/v1` | 2,462 |

## Per business flow

*input* = copies of source events delivered to the flow's input queue; *expected match* = computed by the harness oracle; *MI* columns = the micro-integration's own counters for this run (from `/actuator/payloadfilters`).

| Flow | Filter | Input | Expected match | Selectivity | MI evaluated | MI matched | MI filtered out | MI errors | MI eval µs |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `cashmgt-earmark-cash-out` | sns-policy | 24,011 | 1,222 | 5.1% | 24,011 | 1,222 ✓ | 22,764 | 25 | 14.5 |
| `cashmgt-declined-cash-out` | spel | 24,011 | 691 | 2.9% | 24,011 | 691 ✓ | 23,295 | 25 | 13.8 |
| `banking-interest-bearing-account-authorization-registration` | sns-policy | 24,011 | 3,290 | 13.7% | 24,011 | 3,290 ✓ | 20,696 | 25 | 10.3 |
| `banking-account-operations-purge` | spel | 6,009 | 1,207 | 20.1% | 6,009 | 1,207 ✓ | 4,797 | 5 | 23.7 |
| `creditcycle-credit-statement-transactions` | sns-policy | 15,002 | 3,204 | 21.4% | 15,002 | 3,204 ✓ | 11,782 | 16 | 11.9 |
| `creditcycle-revolving-program-transactions` | spel | 15,002 | 6,043 | 40.3% | 15,002 | 6,043 ✓ | 8,943 | 16 | 12.7 |
| `corporate-bank-available-balances` | sns-policy | 8,991 | 4,453 | 49.5% | 8,991 | 4,453 ✓ | 4,527 | 11 | 13.0 |
| `corporate-key-accounts-authorizations` | sns-policy | 24,011 | 4,398 | 18.3% | 24,011 | 4,398 ✓ | 19,588 | 25 | 12.0 |
| `instantpay-fps-inbound-payments` | spel | 2,462 | 862 | 35.0% | 2,462 | 862 ✓ | 1,597 | 3 | 26.9 |
| `instantpay-sepa-failures` | sns-policy | 1,766 | 264 | 14.9% | 1,766 | 264 ✓ | 1,502 | 0 | 24.6 |
| `instantpay-high-value-payments` | spel | 5,985 | 765 | 12.8% | 5,985 | 765 ✓ | 5,215 | 5 | 25.9 |

## Per consumer queue (SQS equivalents)

| Queue | Fed by flow | Expected | Received | Missing | Unexpected | Duplicates | pf_flow_id header | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `psm-cashmgt.earmark-cash-out` | cashmgt-earmark-cash-out | 1,222 | 1,222 | 0 | 0 | 0 | 100% | 37954.7 | 47958.2 | 48502.4 | 48714.3 |
| `psm-cashmgt.declined-cash-out` | cashmgt-declined-cash-out | 691 | 691 | 0 | 0 | 0 | 100% | 39261.6 | 47701.5 | 47982.5 | 48208.2 |
| `psm-banking.interest-bearing-account-authorization-registration` | banking-interest-bearing-account-authorization-registration | 3,290 | 3,290 | 0 | 0 | 0 | 100% | 38915.0 | 48983.9 | 49217.2 | 49337.6 |
| `psm-banking.account-operations-purge` | banking-account-operations-purge | 1,207 | 1,207 | 0 | 0 | 0 | 100% | 944.3 | 1220.2 | 1371.2 | 1548.1 |
| `psm-audit.account-purges` | banking-account-operations-purge | 1,207 | 1,207 | 0 | 0 | 0 | 100% | 944.3 | 1220.2 | 1371.2 | 1548.1 |
| `psm-creditcycle.credit-statement-transactions` | creditcycle-credit-statement-transactions | 3,204 | 3,204 | 0 | 0 | 0 | 100% | 14702.1 | 21438.5 | 21613.0 | 21770.9 |
| `psm-creditcycle.revolving-program-transactions` | creditcycle-revolving-program-transactions | 6,043 | 6,043 | 0 | 0 | 0 | 100% | 8964.3 | 13212.9 | 13578.2 | 13890.2 |
| `psm-corporate.bank-available-balances` | corporate-bank-available-balances | 4,453 | 4,453 | 0 | 0 | 0 | 100% | 961.6 | 1400.4 | 1574.4 | 1744.8 |
| `psm-corporate.key-accounts-authorizations` | corporate-key-accounts-authorizations | 4,398 | 4,398 | 0 | 0 | 0 | 100% | 39701.0 | 47489.7 | 47925.3 | 48113.1 |
| `psm-instantpay.fps-inbound-payments` | instantpay-fps-inbound-payments | 862 | 862 | 0 | 0 | 0 | 100% | 949.9 | 1261.3 | 1390.0 | 1577.6 |
| `psm-instantpay.sepa-failures` | instantpay-sepa-failures | 264 | 264 | 0 | 0 | 0 | 100% | 946.1 | 1215.6 | 1344.4 | 1385.8 |
| `psm-instantpay.high-value-payments` | instantpay-high-value-payments | 765 | 765 | 0 | 0 | 0 | 100% | 945.1 | 1209.9 | 1350.7 | 1525.0 |

## End-to-end latency (all deliveries)

Publisher send → broker → MI input queue → MI filter → republish → broker → consumer queue → consumer.

| p50 | p90 | p95 | p99 | p99.9 | max |
|---:|---:|---:|---:|---:|---:|
| 9090.8 ms | 44111.2 ms | 46857.5 ms | 48699.6 ms | 49227.1 ms | 49337.6 ms |

Note: with a cloud broker, latency is dominated by network round trips (the message crosses the WAN four times: publish, MI consume, MI republish, consumer receive). The filter itself costs a few microseconds per message.
