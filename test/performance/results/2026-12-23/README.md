# Hare vs. the official RabbitMQ .NET clients

**23 December 2026** · [Reproduce the run](../../README.md) · [Measurements](measurements.csv) · [Stability cycles](stability.csv) · [Verification notes](verification.md)

Hare allocated **93.7% to 99.99% fewer managed bytes per message** in these 24 comparisons. It had higher mean throughput in 19. The strongest result was AMQP 1.0 batch publishing at 100 bytes, where Hare handled 108,336 messages/s against 52,218 for the official client.

**Streams results depended on payload size.** At 100 bytes Hare's batch throughput was 45% higher. At 1,024 bytes it was 42% lower. In the latter workload Hare's concurrent publishes reached 159,789 messages/s, faster than its own batch strategy. This is the first workload I would profile for a throughput improvement.

Three timed iterations per case give a short local comparison. Small differences can fall within run-to-run variation. For example, at 1 KiB the two Streams consumers were less than 1% apart, and the standard deviation of Hare's time per message was 16.6% of the mean.

## Throughput and managed allocations

Each iteration processes 102,400 messages. The ratio divides Hare's throughput by the official client's throughput for the same workload. B/msg measures allocation across the client process, including the adapter. Values below one byte can result from spreading fixed costs across many messages.

| Protocol | Workload | Body B | Official msg/s | Hare msg/s | Ratio | Official B/msg | Hare B/msg |
|---|---|---:|---:|---:|---:|---:|---:|
| AMQP 0-9-1 | Concurrent | 100 | 58,219 | 94,640 | 1.63× | 1881.79 | 0.69 |
| AMQP 0-9-1 | Concurrent | 1,024 | 54,658 | 81,859 | 1.50× | 1839.73 | 0.69 |
| AMQP 0-9-1 | Batch | 100 | 67,057 | 99,001 | 1.48× | 2054.72 | 0.16 |
| AMQP 0-9-1 | Batch | 1,024 | 56,018 | 82,499 | 1.47× | 2026.87 | 0.17 |
| AMQP 0-9-1 | Consume | 100 | 68,738 | 81,032 | 1.18× | 468.29 | 0.69 |
| AMQP 0-9-1 | Consume | 1,024 | 65,622 | 69,753 | 1.06× | 430.59 | 0.38 |
| AMQP 1.0 | Concurrent | 100 | 57,611 | 99,610 | 1.73× | 1753.80 | 0.69 |
| AMQP 1.0 | Concurrent | 1,024 | 55,898 | 82,204 | 1.47× | 2660.53 | 0.69 |
| AMQP 1.0 | Batch | 100 | 52,218 | 108,336 | 2.07× | 1762.92 | 1.16 |
| AMQP 1.0 | Batch | 1,024 | 51,806 | 87,304 | 1.69× | 2670.84 | 1.15 |
| AMQP 1.0 | Consume | 100 | 49,295 | 91,931 | 1.86× | 2370.43 | 0.30 |
| AMQP 1.0 | Consume | 1,024 | 40,546 | 76,467 | 1.89× | 3318.63 | 0.23 |
| Streams | Concurrent | 100 | 232,315 | 254,268 | 1.09× | 769.61 | 0.70 |
| Streams | Concurrent | 1,024 | 153,220 | 159,789 | 1.04× | 776.39 | 2.33 |
| Streams | Batch | 100 | 596,939 | 867,096 | 1.45× | 351.38 | 3.28 |
| Streams | Batch | 1,024 | 226,681 | 132,520 | 0.58× | 352.89 | 22.19 |
| Streams | Consume | 100 | 929,430 | 845,307 | 0.91× | 335.59 | 0.29 |
| Streams | Consume | 1,024 | 116,141 | 115,375 | 0.99× | 2785.86 | 0.29 |

Concurrent publishing uses 256 callers waiting for individual confirmations. Batch publishing uses each client's grouping strategy. The official Streams producer groups sends internally, while Hare gets explicit batches. Consumption includes subscribing and counting deliveries. Only the stability checks inspect the full body.

## Time to confirm one publish

One caller waits for the broker after each of 2,000 messages. Times are the mean and sample standard deviation of three iteration averages, in microseconds per message. These are averages across messages, so they cannot describe tail latency.

| Protocol | Body B | Official µs | Hare µs | Official B/msg | Hare B/msg |
|---|---:|---:|---:|---:|---:|
| AMQP 0-9-1 | 100 | 471.2 ± 22.1 | 479.2 ± 36.4 | 1288.45 | 0.45 |
| AMQP 0-9-1 | 1,024 | 536.2 ± 35.4 | 450.0 ± 5.5 | 1288.45 | 0.45 |
| AMQP 1.0 | 100 | 476.9 ± 30.0 | 453.9 ± 52.7 | 2476.43 | 0.45 |
| AMQP 1.0 | 1,024 | 508.3 ± 78.0 | 480.2 ± 3.7 | 3396.30 | 0.45 |
| Streams | 100 | 518.1 ± 55.5 | 521.1 ± 71.5 | 736.67 | 0.62 |
| Streams | 1,024 | 521.0 ± 68.8 | 484.4 ± 24.3 | 736.79 | 0.79 |

## Stability

All six clients completed 30 lifecycle cycles each across three independent runs. **737,280 messages were confirmed and verified** across 180 cycles. No missing IDs, duplicate IDs, altered bodies or connections remaining after the two-second drain period were observed. All 18 reset checks delivered their marker within 30 seconds.

| Protocol | Client | Cycles passed | Median close ms | Slowest close ms | Resets passed | Median recovery ms (range) |
|---|---|---:|---:|---:|---:|---:|
| AMQP 0-9-1 | Official | 30 / 30 | 31.3 | 52.2 | 3 / 3 | 5042 (5041–5044) |
| AMQP 0-9-1 | Hare | 30 / 30 | 33.6 | 44.6 | 3 / 3 | 188 (188–205) |
| AMQP 1.0 | Official | 30 / 30 | 32.0 | 45.9 | 3 / 3 | 3929 (3588–4344) |
| AMQP 1.0 | Hare | 30 / 30 | 31.7 | 39.8 | 3 / 3 | 86 (73–215) |
| Streams | Official | 30 / 30 | 18.2 | 53.6 | 3 / 3 | 7227 (6008–9274) |
| Streams | Hare | 30 / 30 | 31.5 | 46.2 | 3 / 3 | 146 (92–162) |

Each cycle opens a new client, subscribes, publishes 4,096 numbered 1 KiB bodies, validates delivery and closes. Close time includes consumer stop, destination deletion and disposal. Each reset cuts all proxied TCP connections of an idle subscriber, then sends one marker from another connection. Recovery includes setting up that sender and reflects the default retry policies. Three resets per client cannot establish a production failure rate.

An [earlier Streams run](verification.md#earlier-streams-run) had one official-client receive timeout in 30 cycles. The consumer had seen 1,989 of 4,096 confirmed messages at the deadline. The timeout did not recur in the final run. The [verification notes](verification.md#hare-unit-tests) also describe separate failures in the Hare Release unit tests.

## Environment and scope

- Windows 11 x64, Intel Core i9-13980HX, 32 logical processors, .NET SDK 11.0.101, runtime 11.0.1, concurrent workstation GC, Release.
- RabbitMQ 4.4.2 on local Docker Desktop, loopback ports. The image was `rabbitmq:4-management` at `sha256:55a4d0c7057da93a9888eaba861745a673c863b6fd161e2bb01f0de4802c1df5`.
- Local Hare sources against RabbitMQ.Client 7.3.1, RabbitMQ.AMQP.Client 1.6.0 and RabbitMQ.Stream.Client 1.14.0 from NuGet. Both AMQP protocols use transient messages on durable classic queues. [Broker checks](verification.md) verified the delivery mode.
- BenchmarkDotNet 0.16.0-preview.2, one fresh process and broker per performance case, three warmups, three timed iterations and an extra allocation measurement. Run `./test/performance/compare.ps1 -Quick` from the solution root.
- Managed allocations include the extra work needed to wait for individual confirmations through the official Streams callback API. Broker memory, retained heap and production tail latency were outside this comparison.
