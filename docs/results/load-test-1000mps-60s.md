# Payload Filter Micro-Integration: load test report

| | |
|---|---|
| Run id | `load-20261130-193948` |
| Date | 2026-11-30T19:40:56 |
| Broker | `solace-cloud-client@mmoreno_test02 on tcps://mmorenotest02.messaging.solace.cloud:55443` |
| Target rate | 1000 msg/s for 60 s |
| Message type | TEXT (persistent / guaranteed) |
| Business flows | 11 (= MDK workflows) |
| Consumer queues | 12 (SQS equivalents) |
| **Verdict** | **PASS** |

## Checks

- ✅ Publisher sustained 999.7 msg/s (target 1000, minimum 97%)
- ✅ Broker acknowledged 59,992 / 59,992 published messages (0 NACKs)
- ✅ Exact delivery: 27,600 expected, 27,600 delivered; missing 0, unexpected 0, duplicates 0
- ✅ Micro-integration kept up: backlog drained 0.0 s after publishing stopped (timeout 60 s)

## Throughput

| Stage | Messages | Rate (msg/s) |
|---|---:|---:|
| Published to source topics | 59,992 | 999.7 |
| Copies fanned out by the broker to MI input queues (MI ingress) | 151,247 | 2520.5 |
| Accepted by flow filters and republished (MI egress) | 26,393 | 439.8 |
| Delivered to consumer queues (incl. fan-out) | 27,600 | 459.9 |

Mean publisher ACK latency (publisher → broker → ACK): 113.4 ms

### Source traffic mix

| Source topic | Published |
|---|---:|
| `psm/transactions/transactions/v1` | 14,997 |
| `psm/payments/platform-authorizations/v1` | 24,010 |
| `psm/rules/availables/v1` | 8,991 |
| `psm/accounts/status-changes/v1` | 6,009 |
| `psm/instantpay/bacs/v1` | 1,757 |
| `psm/instantpay/sepa/v1` | 1,766 |
| `psm/instantpay/fps/v1` | 2,462 |

## Per business flow

*input* = copies of source events delivered to the flow's input queue; *expected match* = computed by the harness oracle; *MI* columns = the micro-integration's own counters for this run (from `/actuator/payloadfilters`).

| Flow | Filter | Input | Expected match | Selectivity | MI evaluated | MI matched | MI filtered out | MI errors | MI eval µs |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `cashmgt-earmark-cash-out` | sns-policy | 24,010 | 1,222 | 5.1% | 24,010 | 1,222 ✓ | 22,763 | 25 | 17.1 |
| `cashmgt-declined-cash-out` | spel | 24,010 | 691 | 2.9% | 24,010 | 691 ✓ | 23,294 | 25 | 16.3 |
| `banking-interest-bearing-account-authorization-registration` | sns-policy | 24,010 | 3,290 | 13.7% | 24,010 | 3,290 ✓ | 20,695 | 25 | 12.7 |
| `banking-account-operations-purge` | spel | 6,009 | 1,207 | 20.1% | 6,009 | 1,207 ✓ | 4,797 | 5 | 24.9 |
| `creditcycle-credit-statement-transactions` | sns-policy | 14,997 | 3,203 | 21.4% | 14,997 | 3,203 ✓ | 11,778 | 16 | 17.6 |
| `creditcycle-revolving-program-transactions` | spel | 14,997 | 6,039 | 40.3% | 14,997 | 6,039 ✓ | 8,942 | 16 | 18.2 |
| `corporate-bank-available-balances` | sns-policy | 8,991 | 4,453 | 49.5% | 8,991 | 4,453 ✓ | 4,527 | 11 | 14.9 |
| `corporate-key-accounts-authorizations` | sns-policy | 24,010 | 4,397 | 18.3% | 24,010 | 4,397 ✓ | 19,588 | 25 | 13.9 |
| `instantpay-fps-inbound-payments` | spel | 2,462 | 862 | 35.0% | 2,462 | 862 ✓ | 1,597 | 3 | 26.0 |
| `instantpay-sepa-failures` | sns-policy | 1,766 | 264 | 14.9% | 1,766 | 264 ✓ | 1,502 | 0 | 19.4 |
| `instantpay-high-value-payments` | spel | 5,985 | 765 | 12.8% | 5,985 | 765 ✓ | 5,215 | 5 | 28.4 |

## Per consumer queue (SQS equivalents)

| Queue | Fed by flow | Expected | Received | Missing | Unexpected | Duplicates | pf_flow_id header | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `psm-cashmgt.earmark-cash-out` | cashmgt-earmark-cash-out | 1,222 | 1,222 | 0 | 0 | 0 | 100% | 138.7 | 1011.6 | 1200.4 | 1300.4 |
| `psm-cashmgt.declined-cash-out` | cashmgt-declined-cash-out | 691 | 691 | 0 | 0 | 0 | 100% | 138.1 | 722.2 | 872.5 | 973.8 |
| `psm-banking.interest-bearing-account-authorization-registration` | banking-interest-bearing-account-authorization-registration | 3,290 | 3,290 | 0 | 0 | 0 | 100% | 138.5 | 812.1 | 1001.5 | 1125.3 |
| `psm-banking.account-operations-purge` | banking-account-operations-purge | 1,207 | 1,207 | 0 | 0 | 0 | 100% | 138.2 | 548.6 | 599.2 | 738.8 |
| `psm-audit.account-purges` | banking-account-operations-purge | 1,207 | 1,207 | 0 | 0 | 0 | 100% | 138.2 | 548.6 | 599.2 | 738.8 |
| `psm-creditcycle.credit-statement-transactions` | creditcycle-credit-statement-transactions | 3,203 | 3,203 | 0 | 0 | 0 | 100% | 138.4 | 551.1 | 624.8 | 786.3 |
| `psm-creditcycle.revolving-program-transactions` | creditcycle-revolving-program-transactions | 6,039 | 6,039 | 0 | 0 | 0 | 100% | 138.4 | 546.5 | 623.2 | 787.3 |
| `psm-corporate.bank-available-balances` | corporate-bank-available-balances | 4,453 | 4,453 | 0 | 0 | 0 | 100% | 138.1 | 546.3 | 616.1 | 773.0 |
| `psm-corporate.key-accounts-authorizations` | corporate-key-accounts-authorizations | 4,397 | 4,397 | 0 | 0 | 0 | 100% | 138.3 | 734.5 | 1013.9 | 1243.2 |
| `psm-instantpay.fps-inbound-payments` | instantpay-fps-inbound-payments | 862 | 862 | 0 | 0 | 0 | 100% | 138.2 | 546.0 | 614.8 | 753.4 |
| `psm-instantpay.sepa-failures` | instantpay-sepa-failures | 264 | 264 | 0 | 0 | 0 | 100% | 138.1 | 565.0 | 623.2 | 707.5 |
| `psm-instantpay.high-value-payments` | instantpay-high-value-payments | 765 | 765 | 0 | 0 | 0 | 100% | 138.1 | 535.2 | 610.3 | 707.5 |

## End-to-end latency (all deliveries)

Publisher send → broker → MI input queue → MI filter → republish → broker → consumer queue → consumer.

| p50 | p90 | p95 | p99 | p99.9 | max |
|---:|---:|---:|---:|---:|---:|
| 138.3 ms | 481.9 ms | 578.4 ms | 902.4 ms | 1140.9 ms | 1300.4 ms |

Note: with a cloud broker, latency is dominated by network round trips (the message crosses the WAN four times: publish, MI consume, MI republish, consumer receive). The filter itself costs a few microseconds per message.
