# Verification notes

[Back to the comparison](README.md)

## Workload checks

I read the published AMQP messages back through a separate AMQP 0-9-1 channel on RabbitMQ 4.4.2. The original AMQP 1.0 scenario sent persistent messages with the official client and transient messages with Hare. The comparison now sets `Durable(false)` in the official benchmark adapter. Both clients delivered identical 100-byte payloads with the persistent flag clear in single and batched tests for both AMQP versions. The broker's `list_queues name messages messages_persistent` reported 2,048 messages and zero persistent messages for each of the four batch probes. The report excludes timings from the earlier configuration.

I checked the stability verifier with out-of-order concurrent arrivals, a missing ID, a duplicate, a truncated body, a body from an earlier cycle, an altered byte and an out-of-range ID. The counters distinguished each case. This was an independent check of the verifier and contributed no samples to the reported benchmarks.

## Earlier Streams run

In a [preliminary run of the same Streams lifecycle](streams-pilot.csv), the official client completed 29 of 30 cycles. Run 2, cycle 10 completed all 4,096 publisher confirmations. The wait for the consumer timed out after 30 seconds with 1,989 unique deliveries recorded. There were no duplicates, invalid bodies or connections left open. The client skipped its reset test in that run after the timeout. Hare completed all 30 cycles. All five attempted resets succeeded.

A separate allocation benchmark was active during that preliminary run. The missing count means the verifier did not see those messages before shutdown. The run did not establish the cause or show whether another reader could have retrieved them. The comparison reports the later run separately.

## Hare unit tests

I ran the Release unit test executables on both target runtimes. They exercise in-memory scenarios and have different measurement boundaries from BenchmarkDotNet. The full solution build completed with zero warnings and zero errors.

| Suite | .NET 11 passed / total | .NET 10 passed / total |
|---|---:|---:|
| Core | 173 / 173 | 173 / 173 |
| AMQP 0-9-1 | 264 / 269 | 264 / 269 |
| AMQP 1.0 | 201 / 202 | 202 / 202 |
| Streams | 278 / 278 | 277 / 277 |
| Dependency injection | 36 / 36 | 36 / 36 |

The five [AMQP 0-9-1 allocation checks](../../../unit/AdaskoTheBeAsT.Hare.Amqp091.Test/AllocationTest.cs) on each runtime assert strictly less than **0 bytes per message**. Even an exact zero fails. Readings were 0.104 to 0.164 B/message on .NET 11 and 0.104 to 0.168 B/message on .NET 10. These checks include work done once per 1,000-message run. The limits are unchanged.

The [AMQP 1.0 shutdown test](../../../unit/AdaskoTheBeAsT.Hare.Amqp.Test/ConsumerLifetimeTest.cs) `CloseWaitsForTheHandlerAndReleasesTheRestAsync` failed in the .NET 11 suite and ten isolated repeats. It expects two release frames and one acceptance. Three instrumented repeats showed three releases, one each for IDs 1, 2 and 3, then acceptance of ID 0. The test expects IDs 1 and 2 combined in a range. The observed frames settled each ID once.

The Streams test fixes address compilation and an ordering assumption in the test broker. The super stream test now counts actual responses and checks their correlation IDs because concurrent subscriptions can arrive in a different order from their numeric IDs. The production library sources are unchanged.
