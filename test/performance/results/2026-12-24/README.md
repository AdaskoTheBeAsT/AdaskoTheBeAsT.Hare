# Hare vs. the official RabbitMQ .NET clients, full run

**24 December 2026, short follow-up on 27 December** · [Reproduce the run](../../README.md) · [Verification notes](verification.md) · Linux: [measurements](linux-measurements.csv), [stability](linux-stability.csv) · Windows: [measurements](windows-measurements.csv), [stability](windows-stability.csv) · [Follow-up measurements](follow-up.csv) · [Earlier short run](../2026-12-23/README.md)

This run repeats the comparison with 15 timed iterations per case instead of three, with two more Streams workloads, and in two environments: in a Linux container next to the broker, and on Windows through the port relay of Docker Desktop.

> **The full tables belong to slightly older code.** Afterwards Hare got a new reconnect delay, a larger receive buffer on Windows and two small changes to stream publishing. Only the [follow-up](#follow-up-with-the-current-code) measured the current code, and only for the cases that these changes touch. The stability checks were not repeated.

- **Memory:** Hare allocated 92% to 99.99% fewer managed bytes per message in all 56 comparisons.
- **Speed on Linux:** Hare was at least 5% faster in 21 of 28 comparisons, within 5% in six, and 5% slower in one.
- **Speed on Windows:** Hare was at least 5% faster in 15 of 28 comparisons, within 5% in ten, and more than 5% slower in three.
- **Stability:** All clients passed all 234 checks in each environment, and no client lost a message. Hare recovered faster in every kind of check.

**Where Hare is not better**

- Stream entries of 100 messages of 1 KiB on Windows: 9% slower in the full run. In the follow-up Hare was between 2% faster and 12% slower than the official client.
- Stream entries of 1 KiB messages on Linux: equally fast, but Hare used 30% to 70% more processor time.
- AMQP 1.0 consuming of 1 KiB messages on Linux: equally fast or faster, but Hare used 16% to 27% more processor time.
- Stream batches: about equal. The better client changes with the run and the body size.
- One message at a time on Windows: equal within 5%, because the round trip to the broker takes nearly all of the time.
- Managed memory kept between uses: Hare's AMQP clients hold more than the official ones. See the [notes](verification.md#memory-after-closing).

## Follow-up with the current code

The three slower Windows cases led to a review of the code. In the full run every case has its own broker and its own stream, so two clients never read the same data. The follow-up runs the official client, Hare before the changes and Hare after the changes in turn, in random order, against the same broker and the same stream. Every measurement has its own process.

Median time per message in µs. Less is better.

| Environment | Workload | Body B | Official | Hare before | Hare now | Hare now faster than before |
|---|---|---:|---:|---:|---:|---|
| Windows, 24 December | Streams Consume | 100 | 0.92 | 0.85 | 0.71 | 5 of 5 rounds |
| Windows, 27 December | Streams Consume | 100 | 1.70 | 1.31 | 0.91 | 4 of 5 rounds |
| Windows, 24 December | Streams Consume | 1,024 | 4.66 | 4.87 | 4.22 | 4 of 5 rounds |
| Windows, 27 December | Streams Consume | 1,024 | 8.62 | 8.32 | 8.48 | 3 of 5 rounds |
| Windows, 27 December | Streams EntryLoop | 100 | 0.55 | 0.55 | 0.58 | 1 of 5 rounds |
| Windows, 27 December | Streams EntryLoop | 1,024 | 4.99 | 4.90 | 5.65 | 1 of 5 rounds |
| Windows, 27 December, Hare only | Streams EntryLoop | 1,024 | | 4.83 | 4.78 | 3 of 6 rounds |
| Windows, 24 December | Streams Batch | 100 | 1.70 | 1.51 | 1.51 | 3 of 5 rounds |
| Windows, 27 December | Streams Batch | 100 | 2.44 | 1.78 | 2.13 | 1 of 5 rounds |
| Windows, 24 December | Streams Batch | 1,024 | 3.92 | 3.95 | 3.93 | 3 of 5 rounds |
| Windows, 27 December | Streams Batch | 1,024 | 4.17 | 4.49 | 4.07 | 3 of 5 rounds |
| Windows, 24 December | AMQP 1.0 Consume | 100 | 25.96 | 9.77 | 9.78 | 2 of 5 rounds |
| Windows, 24 December | AMQP 1.0 Consume | 1,024 | 30.34 | 11.84 | 11.87 | 2 of 5 rounds |
| Linux, 27 December | Streams EntryLoop | 100 | 0.093 | 0.066 | 0.070 | 2 of 5 rounds |
| Linux, 27 December | Streams EntryLoop | 1,024 | 0.449 | 0.453 | 0.451 | 4 of 5 rounds |

The machine was busier on 27 December, so its values are higher for every client and vary more. Compare only values from the same row. On Linux, consuming and batches stayed within 5% of the code before. `follow-up.csv` has all values.

What the changes brought:

- **Receive buffer of 1 MiB on Windows.** Consuming 100-byte stream messages takes 17% to 30% less time. At 1 KiB there is no clear effect. The size is now an option of all three clients, like the size of the send buffer.
- **Checking the size of an entry before encoding it.** Hare no longer encodes an entry twice when it does not fit into the current frame. The time did not change measurably.
- **Several free places at once for a waiting batch.** The time did not change measurably.
- **Splitting large writes: tried and removed.** It made entries of 100-byte messages about 20% slower on Windows, 0.53 instead of 0.43 µs.

In the full run Hare used more processor time than the official client for AMQP 1.0 consuming on Linux. In the follow-up this was so only at 1 KiB, 19.1 against 16.5 µs per message. At 100 bytes Hare used less, 9.3 against 10.3 µs. A processor profile showed that almost half of the samples are .NET threads that spin while they wait for the next piece of work. No part of Hare's own code stood out, so nothing was changed.

## How to read the full tables

The ratio divides Hare's throughput by the official client's. SD is the standard deviation of the time per message in percent of the mean, official / Hare. CPU is the processor time of the client process per message. B/msg is the managed memory allocated per message in the whole client process, including the adapter. The [guide](../../README.md#workloads) describes the workloads.

When the broker is the slowest part, both clients reach the same throughput, and only CPU and B/msg show a difference. SendLoop is an example: both clients keep 1,000 messages unconfirmed and are about equally fast. On Linux Hare needs half the processor time for it.

## Linux, clients in a container next to the broker

| Protocol | Workload | Body B | Official msg/s | Hare msg/s | Ratio | SD % | Official CPU µs | Hare CPU µs | Official B/msg | Hare B/msg |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| AMQP 0-9-1 | Publish | 100 | 102,854 | 110,477 | 1.07× | 1.1 / 2.0 | 21.73 | 8.45 | 1,607.1 | 0.9 |
| AMQP 0-9-1 | Publish | 1,024 | 96,673 | 103,205 | 1.07× | 1.1 / 1.9 | 22.42 | 8.52 | 1,557.1 | 5.9 |
| AMQP 0-9-1 | Batch | 100 | 88,203 | 98,646 | 1.12× | 1.3 / 1.0 | 13.10 | 4.06 | 1,695.5 | 0.2 |
| AMQP 0-9-1 | Batch | 1,024 | 80,852 | 89,264 | 1.10× | 2.6 / 1.3 | 14.88 | 4.36 | 1,772.0 | 0.2 |
| AMQP 0-9-1 | Consume | 100 | 86,791 | 94,709 | 1.09× | 1.2 / 1.4 | 20.28 | 11.48 | 409.7 | 0.7 |
| AMQP 0-9-1 | Consume | 1,024 | 62,289 | 71,734 | 1.15× | 1.3 / 0.9 | 38.90 | 30.32 | 372.3 | 2.0 |
| AMQP 0-9-1 | PublishOneByOne | 100 | 8,102 | 9,593 | 1.18× | 5.6 / 5.9 | 137.27 | 111.28 | 1,288.5 | 0.5 |
| AMQP 0-9-1 | PublishOneByOne | 1,024 | 7,457 | 8,498 | 1.14× | 5.3 / 6.7 | 137.86 | 116.10 | 1,288.5 | 0.5 |
| AMQP 1.0 | Publish | 100 | 121,687 | 135,330 | 1.11× | 2.0 / 1.6 | 13.49 | 7.59 | 1,767.5 | 0.7 |
| AMQP 1.0 | Publish | 1,024 | 108,139 | 118,820 | 1.10× | 3.2 / 1.9 | 14.62 | 7.82 | 2,668.5 | 0.7 |
| AMQP 1.0 | Batch | 100 | 134,797 | 138,627 | 1.03× | 2.0 / 1.8 | 9.40 | 5.85 | 1,789.5 | 1.1 |
| AMQP 1.0 | Batch | 1,024 | 115,857 | 118,423 | 1.02× | 1.5 / 2.4 | 11.52 | 7.01 | 2,685.5 | 1.1 |
| AMQP 1.0 | Consume | 100 | 94,527 | 114,133 | 1.21× | 1.7 / 1.8 | 9.91 | 11.51 | 2,371.8 | 0.3 |
| AMQP 1.0 | Consume | 1,024 | 103,627 | 102,357 | 0.99× | 4.0 / 3.8 | 14.93 | 18.95 | 3,323.6 | 0.4 |
| AMQP 1.0 | PublishOneByOne | 100 | 9,216 | 9,898 | 1.07× | 6.4 / 5.6 | 131.57 | 115.92 | 2,472.3 | 0.5 |
| AMQP 1.0 | PublishOneByOne | 1,024 | 8,295 | 8,682 | 1.05× | 6.2 / 4.2 | 132.28 | 121.34 | 3,392.7 | 0.5 |
| Streams | Publish | 100 | 443,831 | 513,489 | 1.16× | 4.8 / 8.0 | 9.62 | 4.04 | 743.7 | 0.7 |
| Streams | Publish | 1,024 | 281,369 | 319,404 | 1.14× | 3.0 / 3.8 | 7.07 | 3.63 | 774.4 | 1.4 |
| Streams | Batch | 100 | 1,065,248 | 1,010,963 | 0.95× | 5.7 / 3.6 | 1.49 | 0.75 | 350.3 | 1.4 |
| Streams | Batch | 1,024 | 417,426 | 465,072 | 1.11× | 4.9 / 4.4 | 1.42 | 1.00 | 351.0 | 19.3 |
| Streams | SendLoop | 100 | 1,145,633 | 1,162,515 | 1.01× | 4.9 / 4.3 | 1.41 | 0.69 | 350.1 | 0.8 |
| Streams | SendLoop | 1,024 | 437,804 | 483,893 | 1.11× | 3.6 / 2.9 | 1.34 | 0.71 | 350.7 | 16.1 |
| Streams | EntryLoop | 100 | 11,156,985 | 16,253,125 | 1.46× | 9.0 / 4.2 | 0.13 | 0.05 | 107.1 | 1.1 |
| Streams | EntryLoop | 1,024 | 2,193,107 | 2,197,094 | 1.00× | 10.7 / 9.3 | 0.42 | 0.55 | 108.2 | 8.4 |
| Streams | Consume | 100 | 2,295,942 | 3,005,537 | 1.31× | 10.1 / 9.4 | 0.73 | 0.49 | 333.3 | 0.3 |
| Streams | Consume | 1,024 | 963,230 | 2,362,525 | 2.45× | 4.5 / 13.4 | 1.79 | 0.86 | 2,712.6 | 0.3 |
| Streams | PublishOneByOne | 100 | 5,386 | 5,826 | 1.08× | 4.0 / 2.8 | 139.70 | 115.69 | 736.7 | 0.6 |
| Streams | PublishOneByOne | 1,024 | 5,346 | 5,735 | 1.07× | 4.0 / 3.8 | 141.60 | 115.23 | 736.9 | 0.7 |

## Windows, through the port relay of Docker Desktop

The relay handles about 250 MB/s here, less than the clients and the broker can do. Streams with 1 KiB messages mostly measure the relay. A Windows client that talks to a broker on another machine was not measured.

| Protocol | Workload | Body B | Official msg/s | Hare msg/s | Ratio | SD % | Official CPU µs | Hare CPU µs | Official B/msg | Hare B/msg |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| AMQP 0-9-1 | Publish | 100 | 52,033 | 97,863 | 1.88× | 1.7 / 1.6 | 83.01 | 10.99 | 1,914.5 | 0.7 |
| AMQP 0-9-1 | Publish | 1,024 | 48,799 | 82,677 | 1.69× | 1.3 / 1.0 | 79.35 | 11.14 | 1,867.2 | 0.7 |
| AMQP 0-9-1 | Batch | 100 | 56,195 | 97,437 | 1.73× | 3.8 / 2.0 | 87.74 | 6.26 | 2,052.1 | 0.2 |
| AMQP 0-9-1 | Batch | 1,024 | 50,016 | 83,463 | 1.67× | 2.6 / 1.3 | 92.62 | 9.31 | 2,060.4 | 0.2 |
| AMQP 0-9-1 | Consume | 100 | 56,973 | 90,784 | 1.59× | 2.4 / 1.8 | 47.61 | 17.40 | 586.2 | 0.6 |
| AMQP 0-9-1 | Consume | 1,024 | 62,567 | 79,478 | 1.27× | 3.2 / 1.7 | 40.59 | 28.08 | 438.7 | 0.6 |
| AMQP 0-9-1 | PublishOneByOne | 100 | 2,230 | 2,345 | 1.05× | 1.0 / 3.1 | 164.06 | 187.50 | 1,288.5 | 0.5 |
| AMQP 0-9-1 | PublishOneByOne | 1,024 | 2,247 | 2,289 | 1.02× | 2.4 / 1.9 | 187.50 | 179.69 | 1,288.5 | 0.5 |
| AMQP 1.0 | Publish | 100 | 46,141 | 113,328 | 2.46× | 1.1 / 2.9 | 30.06 | 9.16 | 1,760.7 | 0.7 |
| AMQP 1.0 | Publish | 1,024 | 43,998 | 90,154 | 2.05× | 1.3 / 1.7 | 31.13 | 10.99 | 2,665.5 | 0.7 |
| AMQP 1.0 | Batch | 100 | 41,941 | 114,926 | 2.74× | 0.9 / 2.3 | 27.31 | 8.39 | 1,773.1 | 1.1 |
| AMQP 1.0 | Batch | 1,024 | 40,864 | 92,680 | 2.27× | 1.7 / 2.0 | 26.86 | 9.00 | 2,682.4 | 1.1 |
| AMQP 1.0 | Consume | 100 | 39,262 | 99,476 | 2.53× | 2.1 / 2.7 | 23.96 | 12.36 | 2,369.9 | 0.3 |
| AMQP 1.0 | Consume | 1,024 | 35,031 | 87,703 | 2.50× | 1.1 / 2.3 | 27.62 | 23.50 | 3,318.1 | 0.2 |
| AMQP 1.0 | PublishOneByOne | 100 | 2,346 | 2,378 | 1.01× | 1.2 / 2.8 | 195.31 | 179.69 | 2,476.4 | 0.5 |
| AMQP 1.0 | PublishOneByOne | 1,024 | 2,233 | 2,233 | 1.00× | 2.4 / 2.1 | 171.88 | 195.31 | 3,396.4 | 0.5 |
| Streams | Publish | 100 | 257,478 | 266,920 | 1.04× | 1.9 / 3.0 | 8.39 | 9.31 | 786.2 | 1.1 |
| Streams | Publish | 1,024 | 156,870 | 162,316 | 1.03× | 1.7 / 2.1 | 13.28 | 7.02 | 781.6 | 1.7 |
| Streams | Batch | 100 | 648,891 | 698,283 | 1.08× | 4.7 / 5.7 | 1.83 | 1.22 | 350.8 | 0.1 |
| Streams | Batch | 1,024 | 253,370 | 244,078 | 0.96× | 2.9 / 3.7 | 1.98 | 1.37 | 350.9 | 11.3 |
| Streams | SendLoop | 100 | 657,978 | 678,943 | 1.03× | 3.8 / 5.2 | 1.98 | 1.22 | 351.0 | 1.2 |
| Streams | SendLoop | 1,024 | 245,644 | 247,970 | 1.01× | 2.6 / 3.2 | 1.83 | 1.53 | 351.0 | 11.1 |
| Streams | EntryLoop | 100 | 1,315,936 | 2,232,965 | 1.70× | 81.3 / 10.1 | 0.32 | 0.17 | 107.3 | 4.0 |
| Streams | EntryLoop | 1,024 | 251,524 | 228,764 | 0.91× | 6.6 / 4.0 | 2.41 | 0.92 | 109.8 | 4.5 |
| Streams | Consume | 100 | 1,168,811 | 1,100,546 | 0.94× | 9.5 / 19.9 | 0.92 | 0.92 | 334.6 | 0.9 |
| Streams | Consume | 1,024 | 219,363 | 190,494 | 0.87× | 14.8 / 14.8 | 4.12 | 3.66 | 2,755.8 | 5.4 |
| Streams | PublishOneByOne | 100 | 2,122 | 2,175 | 1.03× | 3.7 / 1.3 | 234.38 | 179.69 | 736.8 | 0.8 |
| Streams | PublishOneByOne | 1,024 | 2,099 | 2,100 | 1.00× | 1.4 / 3.3 | 187.50 | 156.25 | 736.5 | 0.8 |

The official client's 100-byte EntryLoop samples range from 0.36 to 2.3 µs. Its median is only 5% slower than Hare's median, so the ratio of 1.70 overstates the difference.

Two official Streams cases on Windows failed at first with `ClientTimeoutError` and passed when they were repeated: Batch with 100 bytes and SendLoop with 1,024 bytes. `FailedAttempts` marks them. In the follow-up, three measurements of the official Streams client failed: two consumers did not get all messages within 60 seconds, and one publisher threw an `ArgumentNullException`. No Hare measurement failed.

## Stability

Each check ran three times per client, with ten lifecycle cycles per run. The times are the median and the range. The [guide](../../README.md) describes the checks. Duplicates are allowed after a lost connection, because a publish without an answer is repeated.

Linux:

| Client | Checks passed | Recovery ms | BrokerRestart ms | KillsUnderLoad ms | Failed publishes | Duplicates |
|---|---:|---:|---:|---:|---:|---:|
| Official AMQP 0-9-1 | 39 / 39 | 5,022 (5,021–5,025) | 3,363 (3,240–3,738) | 25,494 (25,461–25,495) | 15,500 (15,488–15,520) | 128 (103–169) |
| Hare AMQP 0-9-1 | 39 / 39 | 129 (84–142) | 505 (411–1,800) | 3,839 (3,354–4,056) | 159 (142–160) | 92 (67–107) |
| Official AMQP 1.0 | 39 / 39 | 3,232 (2,864–4,160) | 1,917 (1,284–2,439) | 31,420 (29,561–32,014) | 18,656 (17,472–19,104) | 86 (68–95) |
| Hare AMQP 1.0 | 39 / 39 | 88 (85–113) | 791 (238–1,680) | 3,660 (3,199–5,492) | 159 (144–160) | 139 (117–147) |
| Official Streams | 39 / 39 | 8,920 (5,640–9,466) | 6,009 (5,871–8,259) | 51,820 (51,194–52,270) | 160 (160–160) | 52 (31–56) |
| Hare Streams | 39 / 39 | 160 (76–183) | 2,107 (2,106–2,820) | 4,986 (3,484–5,733) | 160 (160–160) | 78 (64–120) |

Windows:

| Client | Checks passed | Recovery ms | BrokerRestart ms | KillsUnderLoad ms | Failed publishes | Duplicates |
|---|---:|---:|---:|---:|---:|---:|
| Official AMQP 0-9-1 | 39 / 39 | 5,027 (5,025–5,037) | 3,344 (3,298–3,413) | 25,854 (25,834–25,860) | 12,928 (12,888–12,960) | 149 (148–151) |
| Hare AMQP 0-9-1 | 39 / 39 | 160 (110–178) | 393 (255–480) | 2,765 (1,573–3,992) | 157 (157–158) | 123 (117–130) |
| Official AMQP 1.0 | 39 / 39 | 2,968 (2,643–4,597) | 1,895 (936–2,235) | 30,722 (29,078–37,259) | 15,201 (14,399–18,304) | 107 (78–110) |
| Hare AMQP 1.0 | 39 / 39 | 164 (111–207) | 165 (23–342) | 4,879 (4,846–5,993) | 159 (159–159) | 111 (108–115) |
| Official Streams | 39 / 39 | 7,645 (6,520–10,594) | 7,173 (5,149–8,134) | 51,715 (50,807–55,858) | 160 (160–160) | 124 (113–130) |
| Hare Streams | 39 / 39 | 93 (77–117) | 2,131 (166–2,138) | 4,325 (4,052–24,047) | 158 (155–223) | 141 (131–187) |

One KillsUnderLoad check of Hare Streams on Windows took 24 seconds. The cause was a mistake in Hare's reconnect delay. It is fixed, and a separate test confirmed that. The table still shows the values from before the fix. See the [verification notes](verification.md#a-slow-recovery-found-by-this-comparison).

## What changed since 23 December

- **1 KiB stream batches on Windows:** 0.58× before, 0.96× in this run. The operating system's send buffer of 64 KiB held Hare back. Hare now asks for 1 MiB on Windows. On Linux the ratio is 1.11×.
- **Equal limits for Streams:** both producers now allow 1,000 unconfirmed messages, the default of the official client. Hare's own default stays at 4,096.
- **Reconnecting:** Hare no longer waits longer and longer after connections that worked.

## Environment and scope

- Windows 11 x64, Intel Core i9-13980HX, 32 logical processors, .NET SDK 11.0.101, runtime 11.0.1, Release. The Linux clients ran in `mcr.microsoft.com/dotnet/sdk:11.0` at `sha256:2794448a07118a6eaf00f29ab5d2bf44928517ce5ff86505a63a69230374f599`.
- RabbitMQ 4.4.2 on local Docker Desktop. The image was `rabbitmq:4-management` at `sha256:55a4d0c7057da93a9888eaba861745a673c863b6fd161e2bb01f0de4802c1df5`.
- RabbitMQ.Client 7.3.1, RabbitMQ.AMQP.Client 1.6.0 and RabbitMQ.Stream.Client 1.14.0 from NuGet. Both AMQP protocols use transient messages on durable classic queues.
- BenchmarkDotNet 0.16.0-preview.2 for the full run. Every case has its own process and its own broker. Allocations come from a separate run, so measuring them does not affect the timings. The follow-up used a small program with the same clients and workloads.
- One local broker on one machine. The failover of a cluster, a real network, TLS, latency percentiles and broker memory were not measured. Hare has not been used in production.
