# Verification notes

[Back to the comparison](README.md)

## Which data belongs to which code

The timings, allocations and stability checks of the full run come from complete runs on an idle machine on 24 December. Hare changed afterwards:

1. The reconnect delay, because the stability checks exposed a problem. It is described below. The stability checks were **not** repeated.
2. The receive buffer on Windows, the size check before encoding an entry, and several places at once for a waiting batch. The full run was **not** repeated. The [follow-up](README.md#follow-up-with-the-current-code) measured the affected cases.

The allocation tests of the unit test suites pass with the current code. They check that publishing, confirming, delivering and settling do not allocate per message.

## The follow-up measurements

`follow-up.csv` has 1,014 rows from five short runs.

| Run | Date | What it compared |
|---|---|---|
| A | 24 December | Official, before, and all changes, among them the split writes that were removed later. Windows and Linux. |
| B | 24 December | 100-byte entries on Windows with ten times more messages per value, with and without the split writes and the size check. It was stopped in the last of five rounds. |
| C | 27 December | 100-byte entries on Linux, with and without the size check. |
| D | 27 December | Official, before, and the final code. |
| E | 27 December | 1 KiB entries on Windows: before, final, and the final code without the size check or without the larger receive buffer. |

- The split writes affect only publishing on Windows. For all other cases "with write limit" in run A is the same as the final code, and the comparison uses these values.
- In run A, 100-byte entries on Linux took 21% more time with the changes. Those measurements lasted only about 0.12 seconds each. With ten times more messages, runs C and D found 0.065 against 0.064 µs and 0.070 against 0.066 µs.
- In run D, 1 KiB entries on Windows took 15% more time with the final code. Run E was made to find the reason and found no difference: 4.78 against 4.83 µs, 18 values each.
- Run D took place while an editor and other programs were open. Its values vary more than those of run A.

## A slow recovery found by this comparison

In the full run on Windows, one of three KillsUnderLoad checks of Hare Streams took 24.0 seconds. The other two took 4.3 and 4.1 seconds. No message was lost.

**Cause.** After every lost connection Hare waits a random time below a limit, and the limit doubles with every failure in a row, from 0.2 up to 30 seconds. A connection that worked, but was lost within ten seconds, also counted as a failure. This check resets the connections again right after they work, so the limit kept growing. All three Hare clients share this code.

**Fix.** Only attempts that fail let the limit grow without end. The loss of a connection that had opened now counts as the third failure at most, which means a wait of less than 0.8 seconds. Some delay stays on purpose, so that a client the broker throws out at once does not reconnect in a tight loop.

**Check.** A test program reset the connections of a Hare stream client after every 1,600 confirmed messages. Four copies ran at the same time for 90 seconds each, on Windows.

| | Resets survived | Stalls of more than 4 s | Publishes that waited over 10 s |
|---|---:|---:|---:|
| Before | 47 | 22 | 832 |
| After | 591 | 0 | 0 |

`FailureStreakTest`, `ConnectionSupervisorTest` and `ConsumerTest` cover the new rule.

## Memory after closing

After ten lifecycle cycles Hare's AMQP clients keep more managed memory than the official ones, about 3.5 to 5.5 MB against about 2 MB. A longer test with up to 480 cycles showed that this is not a leak. Hare AMQP 0-9-1 levels off near 17 MB, and only one client and one connection object were alive at the end. The rest are buffers in the shared pool of .NET.

| Client | Managed memory after 150 to 480 cycles |
|---|---:|
| Official AMQP 0-9-1 | about 2.6 MB |
| Hare AMQP 0-9-1 | about 17 MB |
| Hare AMQP 1.0 | about 6.2 MB |
| Official Streams | about 19 MB |
| Hare Streams | about 10.4 MB |

The official Streams client failed one lifecycle check in cycle 75 of this longer test. The error text was not kept, so the cause is unknown.

## Tests

`dotnet build AdaskoTheBeAsT.Hare.slnx --no-incremental` finished without warnings in Debug and Release. The tests ran on .NET 10 and .NET 11. The numbers are the sum of both, in Release.

| Suite | Passed / total |
|---|---:|
| Core | 388 / 388 |
| AMQP 0-9-1 | 544 / 544 |
| AMQP 1.0 | 412 / 412 |
| Streams | 593 / 593 |
| Dependency injection | 72 / 72 |
| AMQP 0-9-1 with a broker | 82 / 82 |
| AMQP 1.0 with a broker | 96 / 96 |
| Streams with a broker | 117 / 117 |

The unit tests also pass in Debug. The allocation tests are skipped there, because async code allocates in Debug.

`ManyLostConnectionsLoseAndDoubleNothingAsync` first ran into its limit of 30 seconds. The client needed 0.8 seconds. The rest was a slow comparison of 2,000 unordered numbers in the test itself. That check now sorts first, and the test takes about 3 seconds.

The two failures that the [notes of 23 December](../2026-12-23/verification.md#hare-unit-tests) describe no longer occur.
