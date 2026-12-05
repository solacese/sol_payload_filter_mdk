# Payload Filter Micro-Integration: load test report

| | |
|---|---|
| Run id | `load-20261130-194109` |
| Date | 2026-11-30T19:41:57 |
| Broker | `solace-cloud-client@mmoreno_test02 on tcps://mmorenotest02.messaging.solace.cloud:55443` |
| Target rate | 2000 msg/s for 30 s |
| Message type | TEXT (persistent / guaranteed) |
| Business flows | 11 (= MDK workflows) |
| Consumer queues | 12 (SQS equivalents) |
| **Verdict** | **PASS** |

## Checks

- ✅ Publisher sustained 1999.0 msg/s (target 2000, minimum 97%)
- ✅ Broker acknowledged 59,998 / 59,998 published messages (0 NACKs)
- ✅ Exact delivery: 27,606 expected, 27,606 delivered; missing 0, unexpected 0, duplicates 0
- ✅ Micro-integration kept up: backlog drained 9.3 s after publishing stopped (timeout 90 s)

## Throughput

| Stage | Messages | Rate (msg/s) |
|---|---:|---:|
| Published to source topics | 59,998 | 1999.0 |
| Copies fanned out by the broker to MI input queues (MI ingress) | 151,261 | 5039.8 |
| Accepted by flow filters and republished (MI egress) | 26,399 | 879.6 |
| Delivered to consumer queues (incl. fan-out) | 27,606 | 919.8 |

Mean publisher ACK latency (publisher → broker → ACK): 94.6 ms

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
| `cashmgt-earmark-cash-out` | sns-policy | 24,011 | 1,222 | 5.1% | 24,011 | 1,222 ✓ | 22,764 | 25 | 15.8 |
| `cashmgt-declined-cash-out` | spel | 24,011 | 691 | 2.9% | 24,011 | 691 ✓ | 23,295 | 25 | 15.0 |
| `banking-interest-bearing-account-authorization-registration` | sns-policy | 24,011 | 3,290 | 13.7% | 24,011 | 3,290 ✓ | 20,696 | 25 | 11.6 |
| `banking-account-operations-purge` | spel | 6,009 | 1,207 | 20.1% | 6,009 | 1,207 ✓ | 4,797 | 5 | 19.9 |
| `creditcycle-credit-statement-transactions` | sns-policy | 15,002 | 3,204 | 21.4% | 15,002 | 3,204 ✓ | 11,782 | 16 | 14.7 |
| `creditcycle-revolving-program-transactions` | spel | 15,002 | 6,043 | 40.3% | 15,002 | 6,043 ✓ | 8,943 | 16 | 15.2 |
| `corporate-bank-available-balances` | sns-policy | 8,991 | 4,453 | 49.5% | 8,991 | 4,453 ✓ | 4,527 | 11 | 13.1 |
| `corporate-key-accounts-authorizations` | sns-policy | 24,011 | 4,398 | 18.3% | 24,011 | 4,398 ✓ | 19,588 | 25 | 12.9 |
| `instantpay-fps-inbound-payments` | spel | 2,462 | 862 | 35.0% | 2,462 | 862 ✓ | 1,597 | 3 | 24.0 |
| `instantpay-sepa-failures` | sns-policy | 1,766 | 264 | 14.9% | 1,766 | 264 ✓ | 1,502 | 0 | 20.6 |
| `instantpay-high-value-payments` | spel | 5,985 | 765 | 12.8% | 5,985 | 765 ✓ | 5,215 | 5 | 25.4 |

## Per consumer queue (SQS equivalents)

| Queue | Fed by flow | Expected | Received | Missing | Unexpected | Duplicates | pf_flow_id header | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `psm-cashmgt.earmark-cash-out` | cashmgt-earmark-cash-out | 1,222 | 1,222 | 0 | 0 | 0 | 100% | 12748.3 | 16130.0 | 16247.8 | 16332.7 |
| `psm-cashmgt.declined-cash-out` | cashmgt-declined-cash-out | 691 | 691 | 0 | 0 | 0 | 100% | 13071.8 | 16685.7 | 16765.2 | 16805.9 |
| `psm-banking.interest-bearing-account-authorization-registration` | banking-interest-bearing-account-authorization-registration | 3,290 | 3,290 | 0 | 0 | 0 | 100% | 12318.7 | 15949.2 | 16064.5 | 16168.9 |
| `psm-banking.account-operations-purge` | banking-account-operations-purge | 1,207 | 1,207 | 0 | 0 | 0 | 100% | 495.7 | 754.2 | 817.2 | 925.7 |
| `psm-audit.account-purges` | banking-account-operations-purge | 1,207 | 1,207 | 0 | 0 | 0 | 100% | 495.7 | 754.2 | 817.2 | 925.7 |
| `psm-creditcycle.credit-statement-transactions` | creditcycle-credit-statement-transactions | 3,204 | 3,204 | 0 | 0 | 0 | 100% | 4820.3 | 5481.8 | 5617.3 | 5740.8 |
| `psm-creditcycle.revolving-program-transactions` | creditcycle-revolving-program-transactions | 6,043 | 6,043 | 0 | 0 | 0 | 100% | 3760.7 | 4219.9 | 4363.4 | 4479.4 |
| `psm-corporate.bank-available-balances` | corporate-bank-available-balances | 4,453 | 4,453 | 0 | 0 | 0 | 100% | 493.5 | 1004.8 | 1282.2 | 1365.7 |
| `psm-corporate.key-accounts-authorizations` | corporate-key-accounts-authorizations | 4,398 | 4,398 | 0 | 0 | 0 | 100% | 11589.9 | 15172.1 | 15281.0 | 15381.6 |
| `psm-instantpay.fps-inbound-payments` | instantpay-fps-inbound-payments | 862 | 862 | 0 | 0 | 0 | 100% | 495.6 | 729.5 | 794.1 | 813.7 |
| `psm-instantpay.sepa-failures` | instantpay-sepa-failures | 264 | 264 | 0 | 0 | 0 | 100% | 491.8 | 699.3 | 792.0 | 807.3 |
| `psm-instantpay.high-value-payments` | instantpay-high-value-payments | 765 | 765 | 0 | 0 | 0 | 100% | 490.8 | 722.1 | 790.2 | 907.4 |

## End-to-end latency (all deliveries)

Publisher send → broker → MI input queue → MI filter → republish → broker → consumer queue → consumer.

| p50 | p90 | p95 | p99 | p99.9 | max |
|---:|---:|---:|---:|---:|---:|
| 3887.1 ms | 14267.9 ms | 15202.5 ms | 16067.7 ms | 16704.3 ms | 16805.9 ms |

Note: with a cloud broker, latency is dominated by network round trips (the message crosses the WAN four times: publish, MI consume, MI republish, consumer receive). The filter itself costs a few microseconds per message.
