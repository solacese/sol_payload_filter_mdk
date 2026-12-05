# 5. Performance and the test harness

The requirement is to show that the micro-integration handles **up to 1,000 messages per second**. The
harness (`payload-filter-test-harness`) proves this end to end against the real Solace Cloud broker, and it
checks the **correctness of every delivery** as well as the rate.

## 5.1 What the load test does

```
 harness publisher ──1,000 msg/s──▶ 7 source topics (PSM producers' "SNS topics")
                                     │ broker fan-out (topic → queue subscriptions)
                                     ▼
                         11 MI input queues  (~2,520 msg/s in total: each event is copied to every subscribed flow)
                                     │
                         Payload Filter MI (11 MDK workflows, SpEL filters)
                                     │ ~440 msg/s matched and republished
                                     ▼
                         11 filtered topics ──▶ 12 consumer queues (one fan-out) ──▶ harness consumers
```

1. **Provision** the 12 consumer queues (idempotent) and subscribe them to the flows' output topics.
2. **Publish** persistent messages at a fixed rate (default 1,000 msg/s for 60 s), with a seeded realistic
   mix: 40% PlatformAuthorizations, 25% Transactions, 15% Availables, 10% AccountStatusChanges, 10% InstantPay.
   0.1% of the messages are deliberately not JSON, to exercise `on-error: DROP`.
3. For every published event, the **oracle** (the same flow file and filter engine) computes which consumer
   queues must receive it. Each body carries a `_harness` block `{run, seq, sent_us}`, a normal payload
   field that no filter references.
4. **Consume** all 12 queues with client-ACK and record, per queue and sequence number, how many times each
   message arrived, plus the end-to-end latency.
5. Wait for broker ACKs and for the deliveries to drain, then compare and write a Markdown report to
   `reports/`. The MI's own counters (`/actuator/payloadfilters`) are included and checked against the oracle.

**PASS** requires all of:

- the publisher sustained ≥ 97% of the target rate;
- the broker ACKed every message;
- exact delivery on every queue: 0 missing, 0 unexpected (a message the filter should have dropped), 0 duplicates;
- the backlog drained within the timeout (the MI kept up).

## 5.2 Running it

```bat
scripts\build.cmd                 :: build + unit tests
scripts\run-mi.cmd                :: terminal 1: start the micro-integration
scripts\harness.cmd validate      :: offline: compile filters, expected selectivity
scripts\harness.cmd samples       :: 16 curated events, explained one by one
scripts\harness.cmd load          :: 1,000 msg/s for 60 s (exit code 0 = PASS)
scripts\harness.cmd load --harness.load.rate=2000 --harness.load.duration=30s
```

## 5.3 Results (Solace Cloud `mmoreno_test02`, MI and harness on a Windows 11 laptop, JDK 21)

Full reports: [results/load-test-1000mps-60s.md](results/load-test-1000mps-60s.md),
[results/load-test-2000mps-30s-headroom.md](results/load-test-2000mps-30s-headroom.md),
[results/load-test-1000mps-60s-before-tcp-tuning.md](results/load-test-1000mps-60s-before-tcp-tuning.md).

### 1,000 msg/s for 60 s: **PASS**

| Metric | Value |
|---|---|
| Published to source topics | 59,992 messages, **999.7 msg/s**, 0 NACKs |
| MI ingress (broker fan-out to the 11 input queues) | 151,247 messages, **2,520 msg/s** |
| MI egress (accepted and republished) | 26,393 messages, 440 msg/s (selectivity 3% to 50% per flow) |
| Delivered to consumer queues | **27,600 / 27,600 expected: 0 missing, 0 unexpected, 0 duplicates** |
| MI counters vs oracle | `matched` identical for all 11 flows ✓ |
| Backlog after publishing stopped | **0.0 s** |
| End-to-end latency, publisher → consumer (4 WAN crossings) | **p50 138 ms**, p90 482 ms, p99 902 ms, max 1.3 s |
| Filter cost inside the MI (parse + SpEL) | 13 to 28 µs per message per flow |

### Additional runs

| Scenario | MI ingress | Result |
|---|---|---|
| 100% PlatformAuthorizations at 1,000 msg/s: 4 flows each get 1,000 msg/s | 4,000 msg/s | PASS, exact; p50 138 ms, p99 331 ms, no backlog |
| **2,000 msg/s** standard mix, 30 s (2× the requirement) | 5,040 msg/s | PASS (exact delivery, drained in 9 s), but latency grows (p50 3.9 s): one MI instance saturates here |
| 1,000 msg/s **before** TCP tuning (JCSMP default 64 KB socket buffers) | capped at ~1,450 msg/s | Exact delivery, but backlog of 48 s; p50 9 s |

### The one tuning that mattered: TCP socket buffers

The first run delivered every message exactly, but it fell behind. Thread dumps showed the MI's consumer
threads **idle, waiting for messages**, and the total MI ingress was flat at about 1,450 msg/s, however
the traffic was spread across flows. All input flows share **one TCP connection** to the broker, and JCSMP's
default 64 KB receive buffer limits a connection to roughly `buffer ÷ round-trip time`. Raising the socket
buffers to 4 MB (`solace.java.api-properties` in `solace-broker.yml`) removed the cap:

| | Before (64 KB) | After (4 MB) |
|---|---|---|
| MI ingress | ~1,450 msg/s (capped) | ≥ 4,000 msg/s |
| Backlog when publishing stops | 47.7 s | 0.0 s |
| End-to-end p50 / p99 | 9.1 s / 48.7 s | 0.14 s / 0.9 s |

This is a property of WAN links, not of the filter. On a broker in the same data centre / VPC as the MI
(sub-millisecond RTT), the default buffers would be enough.

## 5.4 Where the time and CPU go

* **Filtering is negligible.** The in-process benchmark (`SpelPayloadFilterThroughputTest`) measures
  parse + evaluate at **≈ 4.6 µs per message**, about 217,000 msg/s on one core. Inside the running MI,
  with all flows in parallel, it measures 13 to 28 µs. At 2,520 evaluations per second that is about 5% of
  one core.
* **Latency is network.** Each delivered message crosses the WAN four times (publish, MI consume, MI
  republish, consumer receive), plus two persistence confirmations. The publisher's ACK round trip alone
  averaged 114 ms. With the MI deployed next to the broker, end-to-end latency is in the low milliseconds.
* **Fan-out multiplies ingress.** MI ingress = Σ over flows of each flow's source traffic. Four flows on
  PlatformAuthorizations means four copies of each authorization. Size the MI for ingress, not for the
  publish rate.

## 5.5 Scaling beyond one instance

| Lever | How | Effect |
|---|---|---|
| Co-locate MI and broker | Deploy the MI in the same region/VPC as the Solace Cloud service | Removes WAN latency; much higher per-connection throughput |
| More instances | Run N copies of the MI with the same config (input queues are non-exclusive) | N× connections and CPU; the broker load-balances |
| Split by team | One MI deployment per consuming team (own `payload-filter-flows.yml`) | Isolation + parallelism; mirrors team ownership of SNS subscriptions |
| Per-flow concurrency | `consumer-concurrency: 2..8` for a hot flow | More threads on one queue (ordering not guaranteed) |
| Narrow topic subscriptions | Subscribe input queues to the most specific topics possible | Less ingress to filter |

Before production, re-run `scripts\harness.cmd load` with the real flow file and a representative
`traffic-mix` to size the deployment.
