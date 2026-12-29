# Comparing Hare with the official RabbitMQ clients

[Read the measured results](results/2026-12-24/README.md) ([earlier short run](results/2026-12-23/README.md)) or run all three comparisons from the solution root with PowerShell 7, .NET 11 and a local Docker engine.

```powershell
.\test\performance\compare.ps1 -Quick
```

The runner uses Release builds and starts temporary RabbitMQ containers with random ports bound to loopback. Set `HARE_RABBITMQ_IMAGE` to select an image instead of `rabbitmq:4-management`. Run on an otherwise idle machine. Leave enough time for 56 separate broker starts per suite and the stability checks. `-Quick` runs one suite, the full comparison runs two.

### Without the port relay of Docker Desktop

On Windows and macOS every byte passes the port relay of Docker Desktop. It handles about 250 MB/s here, less than the clients and the broker can do, so large messages mostly measure the relay. Add `-InContainer` to run the clients in a Linux container next to the broker:

```powershell
.\test\performance\compare.ps1 -InContainer
```

The script copies the sources into a container with the .NET SDK (`-SdkImage` selects another image), gives it the Docker socket so that it can start the brokers, and sets `HARE_RABBITMQ_DIRECT=true`. With that variable the clients use the address of the broker container instead of a published port. Use it only where that address can be reached.

| Protocol | Hare project suffix | Official NuGet package |
|---|---|---|
| AMQP 0-9-1 | Amqp091 | RabbitMQ.Client |
| AMQP 1.0 | Amqp | RabbitMQ.AMQP.Client |
| Streams | Streams | RabbitMQ.Stream.Client |

[Directory.Packages.props](../../Directory.Packages.props) pins the official versions. Only test projects reference them.

## Workloads

Each BenchmarkDotNet case gets its own client process and broker. Payloads are 100 or 1,024 bytes. AMQP publishes use transient messages on durable classic queues. Streams use the stream protocol and its own storage semantics.

| Operation | Messages per iteration | Work included |
|---|---:|---|
| PublishOneByOne | 2,000 | One outstanding message. Wait for broker confirmation before sending the next. |
| Publish | 102,400 | 256 callers. Each waits for its own confirmation. |
| Batch | 102,400 | Wait for every confirmation using the strategies described below. |
| Consume | 102,400 | Subscribe and count deliveries. Acknowledge AMQP messages. Stop the consumer outside the measurement. |
| SendLoop (Streams) | 102,400 | One loop sends message after message and keeps up to 1,000 of them unconfirmed. |
| EntryLoop (Streams) | 1,024,000 | The same loop, but each send is one entry of 100 messages without compression (a sub-entry batch). |

Hare sends batches of 256 from eight callers. The official AMQP clients use eight callers that each start 256 individual publishes and await the group. The official Streams producer batches internally, with one send loop and a confirmation callback. Batch results compare these application strategies. The official Streams adapter uses a completion source per message when the workload requires an individual confirmation.

**SendLoop and EntryLoop compare the stream clients under equal conditions.** One loop sends as fast as the limit allows, so every confirmation makes room for the next message. All stream producers in all workloads allow 1,000 unconfirmed messages, the default of the official client. Hare's own default is 4,096, which is faster for small messages with both clients.

Both consumers read data prepared by the same official publisher. Queue prefetch or link credit is 256. Streams readers start at the beginning with ten initial credits. The throughput test counts deliveries without reading the full payload. The stability test reads and checks every byte.

## Measurements

- `-Quick` uses three warmups and three timed iterations. BenchmarkDotNet's memory diagnoser measures allocations in an additional invocation. Without `-Quick`, a separate timing run uses five warmups and 15 measured iterations.
- `measurements.csv` includes the individual timing samples, mean, standard deviation, throughput and managed allocation totals. Throughput is the reciprocal of mean time per message. A ratio above 1 means higher throughput than the official client for that protocol, operation and size. Only one-at-a-time publishing measures individual confirmation latency.
- `ClientCpuUs` is the processor time of the client process per message, the median of all iterations. When the broker or the network is the slowest part, two clients reach the same throughput, and only this number shows which one works less.
- `FailedAttempts` counts how often a case failed before it completed. The runner repeats a failed case up to two times and uses the last attempt. If a case still fails, the run goes on, but the script ends with an error and writes no CSV files.
- Allocations include the whole client process, including asynchronous work and the test adapter. The broker runs in Docker. A fraction of a byte per message can reflect fixed costs spread across an iteration. The number says nothing about retained heap size.
- `stability.csv` has one row for every check. The runner defaults to three independent runs with ten lifecycle checks per client. Change these with `-Repetitions` and `-Cycles`.

## Stability checks

Every client runs in its own process with its own broker, and reaches it through a TCP proxy that can reset connections. Every check opens a new client with a consumer and closes it at the end.

| Check | What happens |
|---|---|
| Lifecycle | Publish 4,096 distinct 1 KiB bodies in groups of 256, wait for confirms and deliveries, then close at once. |
| Recovery | Reset all connections of an idle consumer, then send one marker from another connection. |
| BrokerRestart | Stop and start RabbitMQ in the container while a consumer is idle, then send a marker until it arrives. |
| KillsUnderLoad | 32 callers publish 9,600 messages while a consumer receives them. All connections are reset five times, each time after another sixth is confirmed. The application repeats every publish that fails or takes more than 10 seconds. |

A check passes when every message arrived with the right content, the client confirmed all of them, and no connection is left two seconds after closing. Duplicates fail a check, except where messages are repeated on purpose (`AllowsDuplicates`). Message IDs may arrive in any order.

| Column | Meaning |
|---|---|
| `FailedPublishes` | Publishes that the application had to repeat in KillsUnderLoad |
| `ElapsedMs` | The whole check, including connecting and closing |
| `RecoveryMs` | From the end of the fault until the marker arrived. It includes the marker's own connection and reflects the default retry policies. |
| `CloseMs` | Stopping the consumer, deleting the queue or stream, and disposing the client |
| `HeapBytes` | Managed memory in use after closing and a full collection. Growth from cycle to cycle would be a leak. |

A limit of 30 seconds applies to each step, and of three minutes to publishing in KillsUnderLoad. A timeout is a failure. After a failure the client's remaining checks are skipped, because its queue or stream may not be empty, and the next client starts.

These checks use one local broker. They do not cover the failover of a cluster.

## Running individual checks

From `test/performance/AdaskoTheBeAsT.Hare.PerformanceTests`, run any of the following commands.

```powershell
dotnet run -c Release -- --filter '*Amqp091PublishBenchmarks*' --quick
dotnet run -c Release -- --filter '*StreamConsumeBenchmarks*' --allocations
dotnet run -c Release -- --stability 10
dotnet run -c Release -- --stability 10 HareStreamScenario
```

The PowerShell runner saves logs, BenchmarkDotNet reports and CSV files under `test/performance/artifacts/<timestamp>`. Use `-OutputDirectory` for a new output directory. To regenerate CSV files from existing logs, specify that directory with `-ReportOnly` and the same `-Quick`, `-Repetitions` and `-Cycles` settings. A failure returns a nonzero exit code. Check the log for the failed case before interpreting partial results.
