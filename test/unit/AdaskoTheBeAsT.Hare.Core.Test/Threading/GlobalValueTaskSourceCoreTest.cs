using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Test.Connections;
using AdaskoTheBeAsT.Hare.Core.Threading;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Threading;

public sealed class GlobalValueTaskSourceCoreTest
{
    [Fact]
    public async Task CompletesAsynchronouslyOffSignalingThreadAsync()
    {
        var source = new TestGlobalValueTaskSource<int>();
        using var continuationGate = new ManualResetEventSlim();
        using var signalReturned = new ManualResetEventSlim();
        var continuationThreadId = 0;
        var continuationIsThreadPool = false;

        // Starting the async method synchronously runs up to OnCompleted before returning the Task.
        var waitTask = AwaitAndCaptureAsync();

        var signalThreadId = 0;
        var signaler = new Thread(() =>
        {
            signalThreadId = Environment.CurrentManagedThreadId;
            source.SetResult(42);
            signalReturned.Set();
            continuationGate.Set();
        })
        {
            IsBackground = true,
        };
        signaler.Start();

        signalReturned.Wait(TimeSpan.FromSeconds(5)).Should().BeTrue();
        (await waitTask.WaitAsync(TimeSpan.FromSeconds(5))).Should().Be(42);
        continuationThreadId.Should().NotBe(signalThreadId);
        continuationIsThreadPool.Should().BeTrue();
        signaler.Join(TimeSpan.FromSeconds(5)).Should().BeTrue();
        return;

        async Task<int> AwaitAndCaptureAsync()
        {
            var value = await source.WaitAsync().ConfigureAwait(false);
            continuationThreadId = Environment.CurrentManagedThreadId;
            continuationIsThreadPool = Thread.CurrentThread.IsThreadPoolThread;
            continuationGate.Wait(TimeSpan.FromSeconds(5)).Should().BeTrue();
            return value;
        }
    }

    [Fact]
    public void OnCompletedAfterSetResultStillDispatchesAsynchronously()
    {
        var source = new TestGlobalValueTaskSource<int>();
        source.SetResult(99);

        using var callerGate = new ManualResetEventSlim();
        using var done = new ManualResetEventSlim();
        var continuationThreadId = 0;
        var callerThreadId = 0;

        var caller = new Thread(() =>
        {
            callerThreadId = Environment.CurrentManagedThreadId;
            source.OnCompleted(
                _ =>
                {
                    continuationThreadId = Environment.CurrentManagedThreadId;
                    callerGate.Wait(TimeSpan.FromSeconds(5)).Should().BeTrue();
                    done.Set();
                },
                state: null,
                source.Version,
                ValueTaskSourceOnCompletedFlags.None);
            callerGate.Set();
        })
        {
            IsBackground = true,
        };
        caller.Start();

        done.Wait(TimeSpan.FromSeconds(5)).Should().BeTrue();
        caller.Join(TimeSpan.FromSeconds(5)).Should().BeTrue();
        continuationThreadId.Should().NotBe(callerThreadId);
        source.GetResult(source.Version).Should().Be(99);
    }

    [Fact]
    public void ValidatesTokensStatusAndIllegalTransitions()
    {
        var source = new TestGlobalValueTaskSource<int>();
        var token0 = source.Version;

        source.GetStatus(token0).Should().Be(ValueTaskSourceStatus.Pending);
        source.Invoking(s => s.GetResult(token0)).Should().Throw<InvalidOperationException>();
        source.Invoking(s => s.OnCompleted(null!, state: null, token0, ValueTaskSourceOnCompletedFlags.None))
            .Should()
            .Throw<ArgumentNullException>();
        source.Invoking(s => s.SetException(null!)).Should().Throw<ArgumentNullException>();

        source.OnCompleted(_ => { }, state: null, token0, ValueTaskSourceOnCompletedFlags.None);
        source.Invoking(s => s.OnCompleted(_ => { }, state: null, token0, ValueTaskSourceOnCompletedFlags.None))
            .Should()
            .Throw<InvalidOperationException>();

        source.SetResult(7);
        source.GetStatus(token0).Should().Be(ValueTaskSourceStatus.Succeeded);
        source.GetResult(token0).Should().Be(7);
        source.Invoking(s => s.SetResult(8)).Should().Throw<InvalidOperationException>();
        source.Invoking(s => s.SetException(new InvalidOperationException("dup")))
            .Should()
            .Throw<InvalidOperationException>();

        source.Reset();
        var stale = token0;
        source.Version.Should().NotBe(stale);
        source.Invoking(s => s.GetStatus(stale)).Should().Throw<InvalidOperationException>();
        source.Invoking(s => s.GetResult(stale)).Should().Throw<InvalidOperationException>();
        source.Invoking(s => s.OnCompleted(_ => { }, state: null, stale, ValueTaskSourceOnCompletedFlags.None))
            .Should()
            .Throw<InvalidOperationException>();
    }

    [Fact]
    public void PreservesFaultedAndCanceledStatusAndStackTrace()
    {
        var source = new TestGlobalValueTaskSource<int>();
        var faultToken = source.Version;
        var fault = CaptureFaultedException();

        source.SetException(fault);
        source.GetStatus(faultToken).Should().Be(ValueTaskSourceStatus.Faulted);
        var caught = source.Invoking(s => s.GetResult(faultToken))
            .Should()
            .Throw<InvalidOperationException>()
            .Which;
        caught.Should().BeSameAs(fault);
        caught.StackTrace.Should().Contain(nameof(CaptureFaultedException));

        source.Reset();
        var cancelToken = source.Version;
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        source.SetException(new OperationCanceledException(cts.Token));
        source.GetStatus(cancelToken).Should().Be(ValueTaskSourceStatus.Canceled);
        source.Invoking(s => s.GetResult(cancelToken))
            .Should()
            .Throw<OperationCanceledException>()
            .Which.CancellationToken.Should()
            .Be(cts.Token);
    }

    [Fact]
    public async Task HonorsCustomSynchronizationContextWhenRequestedAndBypassesWithConfigureAwaitFalseAsync()
    {
        var syncContext = new RecordingSynchronizationContext();
        var sourceWithContext = new TestGlobalValueTaskSource<int>();
        var previous = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(syncContext);
        Task<int> capturedTask;
        try
        {
            capturedTask = AwaitWithContextAsync(sourceWithContext);
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(previous);
        }

        sourceWithContext.SetResult(11);
        (await capturedTask.WaitAsync(TimeSpan.FromSeconds(5))).Should().Be(11);
        syncContext.PostCount.Should().BeGreaterThanOrEqualTo(1);

        var bypassSyncContext = new RecordingSynchronizationContext();
        var sourceBypassed = new TestGlobalValueTaskSource<int>();
        previous = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(bypassSyncContext);
        Task<int> bypassedTask;
        try
        {
            bypassedTask = AwaitWithoutContextAsync(sourceBypassed);
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(previous);
        }

        sourceBypassed.SetResult(22);
        (await bypassedTask.WaitAsync(TimeSpan.FromSeconds(5))).Should().Be(22);
        bypassSyncContext.PostCount.Should().Be(0);
    }

    [Fact]
    public async Task HonorsCustomTaskSchedulerWhenRequestedAsync()
    {
        var scheduler = new RecordingTaskScheduler();
        var source = new TestGlobalValueTaskSource<int>();
        using var registered = new ManualResetEventSlim();
        using var executed = new ManualResetEventSlim();
        TaskScheduler? observedScheduler = null;

        await Task.Factory.StartNew(
                () =>
                {
                    var previous = SynchronizationContext.Current;
                    SynchronizationContext.SetSynchronizationContext(syncContext: null);
                    try
                    {
                        source.OnCompleted(
                            _ =>
                            {
                                observedScheduler = TaskScheduler.Current;
                                executed.Set();
                            },
                            state: null,
                            source.Version,
                            ValueTaskSourceOnCompletedFlags.UseSchedulingContext);
                        registered.Set();
                    }
                    finally
                    {
                        SynchronizationContext.SetSynchronizationContext(previous);
                    }
                },
                CancellationToken.None,
                TaskCreationOptions.DenyChildAttach,
                scheduler)
            .WaitAsync(TimeSpan.FromSeconds(5));

        registered.Wait(TimeSpan.FromSeconds(5)).Should().BeTrue();
        var beforeSignal = scheduler.QueueCount;
        source.SetResult(5);

        executed.Wait(TimeSpan.FromSeconds(5)).Should().BeTrue();
        scheduler.QueueCount.Should().BeGreaterThan(beforeSignal);
        observedScheduler.Should().BeSameAs(scheduler);
    }

    [Fact]
    public void FlowsExecutionContextAcrossThreadsAndSupportsReentrantInvocation()
    {
        var ambient = new AsyncLocal<string?>();
        var outer = new TestGlobalValueTaskSource<int>();
        var inner = new TestGlobalValueTaskSource<int>();
        using var done = new ManualResetEventSlim();
        string? observedOuter = null;
        string? observedInner = null;

        ambient.Value = "outer-value";
        outer.OnCompleted(
            _ =>
            {
                observedOuter = ambient.Value;
                ambient.Value = "inner-value";
                inner.OnCompleted(
                    _ =>
                    {
                        observedInner = ambient.Value;
                        done.Set();
                    },
                    state: null,
                    inner.Version,
                    ValueTaskSourceOnCompletedFlags.FlowExecutionContext);
                inner.SetResult(2);
            },
            state: null,
            outer.Version,
            ValueTaskSourceOnCompletedFlags.FlowExecutionContext);

        ambient.Value = "caller-changed";
        outer.SetResult(1);

        done.Wait(TimeSpan.FromSeconds(5)).Should().BeTrue();
        observedOuter.Should().Be("outer-value");
        observedInner.Should().Be("inner-value");
    }

    [Fact]
    public async Task SurvivesConcurrentOnCompletedAndSetResultRacesAsync()
    {
        const int iterations = 20_000;
        var source = new TestGlobalValueTaskSource<int>();

        for (var i = 0; i < iterations; i++)
        {
            var token = source.Version;
            var expected = i;
            var expectedMessage = string.Create(CultureInfo.InvariantCulture, $"err-{expected}");
            var fail = (i & 7) == 0;
            using var gate = new ManualResetEventSlim();
            using var done = new ManualResetEventSlim();
            var callbackCount = 0;

            var signaler = Task.Run(() =>
            {
                gate.Wait();
                if (fail)
                {
                    source.SetException(new InvalidOperationException(expectedMessage));
                }
                else
                {
                    source.SetResult(expected);
                }
            });

            gate.Set();
            source.OnCompleted(
                _ =>
                {
                    Interlocked.Increment(ref callbackCount);
                    done.Set();
                },
                state: null,
                token,
                ValueTaskSourceOnCompletedFlags.None);

            await signaler.WaitAsync(TimeSpan.FromSeconds(5));
            done.Wait(TimeSpan.FromSeconds(5)).Should().BeTrue();
            callbackCount.Should().Be(1);

            if (fail)
            {
                source.Invoking(s => s.GetResult(token))
                    .Should()
                    .Throw<InvalidOperationException>()
                    .WithMessage(expectedMessage);
            }
            else
            {
                source.GetResult(token).Should().Be(expected);
            }

            source.Reset();
        }
    }

    [Fact]
    public async Task CoreWaitersNeverRunUserContinuationsInlineOnSignalingThreadAsync()
    {
        await AssertContinuationOffSignalingThreadAsync(
            setup: () =>
            {
                var window = new PublishWindow(4);
                window.TryEnter().Should().BeTrue();
                var publish = PendingPublish.Rent();
                lock (window.Gate)
                {
                    window.Add(1, publish);
                }

                return (publish.WaitAsync(CancellationToken.None), (Action)(() => window.Complete(1)));
            });

        await AssertContinuationOffSignalingThreadAsync(
            setup: () =>
            {
                var gate = new CreditGate(0);
                return (gate.TakeAsync(CancellationToken.None), (Action)(() => gate.Release()));
            });

        await AssertContinuationOffSignalingThreadAsync(
            setup: () =>
            {
                var signal = new AsyncSignal();
                return (signal.WaitAsync(), (Action)(() => signal.Set()));
            });

        using var outbound = new OutboundQueue(16);
        outbound.TryWrite(new TestFrame(new byte[32])).Should().BeTrue();
        await AssertContinuationOffSignalingThreadAsync(
            setup: () =>
                (outbound.WaitForCapacityAsync(CancellationToken.None),
                    (Action)(() => outbound.TryTake(out _).Should().BeTrue())));
    }

    [Fact]
    public void SteadyStateDispatchDoesNotAllocateAndIgnoresBaseSynchronizationContext()
    {
        var source = new TestGlobalValueTaskSource<int>();
        using var done = new ManualResetEventSlim();
        Action<object?> callback = static state => ((ManualResetEventSlim)state!).Set();
        var baseContext = new SynchronizationContext();

        var previous = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(baseContext);
        try
        {
            // Warm up JIT and static delegates before measuring allocations.
            for (var i = 0; i < 64; i++)
            {
                RunCycle(source, done, callback, ValueTaskSourceOnCompletedFlags.None);
                RunCycle(source, done, callback, ValueTaskSourceOnCompletedFlags.UseSchedulingContext);
                RunCycle(source, done, callback, ValueTaskSourceOnCompletedFlags.FlowExecutionContext);
            }

            var before = GC.GetAllocatedBytesForCurrentThread();
            const int iterations = 256;
            for (var i = 0; i < iterations; i++)
            {
                RunCycle(source, done, callback, ValueTaskSourceOnCompletedFlags.None);
                RunCycle(source, done, callback, ValueTaskSourceOnCompletedFlags.UseSchedulingContext);
                RunCycle(source, done, callback, ValueTaskSourceOnCompletedFlags.FlowExecutionContext);
            }

            // Allows for amortized 8-byte/item ThreadPool global-queue segment growth while catching any per-operation
            // object allocation (minimum 24 bytes).
            var bytesPerDispatch = (GC.GetAllocatedBytesForCurrentThread() - before) / (double)(iterations * 3);
            bytesPerDispatch.Should().BeLessThan(16);
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(previous);
        }
    }

    [Fact]
    public void ResetWrapsVersionCleanlyAcrossShortBoundary()
    {
        var source = new TestGlobalValueTaskSource<int>();
        var initial = source.Version;

        for (var i = 0; i < 65_536; i++)
        {
            source.Reset();
        }

        source.Version.Should().Be(initial);
        source.SetResult(123);
        source.GetResult(source.Version).Should().Be(123);
    }

    private static void RunCycle(
        TestGlobalValueTaskSource<int> source,
        ManualResetEventSlim done,
        Action<object?> callback,
        ValueTaskSourceOnCompletedFlags flags)
    {
        var token = source.Version;
        done.Reset();
        source.OnCompleted(callback, done, token, flags);
        source.SetResult(1);
        if (!done.Wait(TimeSpan.FromSeconds(5)))
        {
            throw new TimeoutException("Continuation did not complete in time.");
        }

        if (source.GetResult(token) != 1)
        {
            throw new InvalidOperationException("Unexpected result from value task source.");
        }

        source.Reset();
    }

    private static async Task AssertContinuationOffSignalingThreadAsync(
        Func<(ValueTask Wait, Action Signal)> setup)
    {
        var (wait, signal) = setup();
        using var unblockContinuation = new ManualResetEventSlim();
        using var signalFinished = new ManualResetEventSlim();
        var continuationThreadId = 0;

        // Starting the async local function synchronously registers OnCompleted before signaling starts.
        var awaiterTask = AwaitAndBlockAsync();

        var signalingThreadId = 0;
        var signalingThread = new Thread(() =>
        {
            signalingThreadId = Environment.CurrentManagedThreadId;
            signal();
            signalFinished.Set();
            unblockContinuation.Set();
        })
        {
            IsBackground = true,
        };
        signalingThread.Start();

        signalFinished.Wait(TimeSpan.FromSeconds(5)).Should().BeTrue();
        await awaiterTask.WaitAsync(TimeSpan.FromSeconds(5));
        signalingThread.Join(TimeSpan.FromSeconds(5)).Should().BeTrue();
        continuationThreadId.Should().NotBe(signalingThreadId);
        return;

        async Task AwaitAndBlockAsync()
        {
            await wait.ConfigureAwait(false);
            continuationThreadId = Environment.CurrentManagedThreadId;

            // If the continuation ran inline on the signaling thread, this wait would deadlock until timeout.
            unblockContinuation.Wait(TimeSpan.FromSeconds(5)).Should().BeTrue();
        }
    }

    private static async Task<int> AwaitWithContextAsync(TestGlobalValueTaskSource<int> source) =>
        await source.WaitAsync();

    private static async Task<int> AwaitWithoutContextAsync(TestGlobalValueTaskSource<int> source) =>
        await source.WaitAsync().ConfigureAwait(false);

    private static InvalidOperationException CaptureFaultedException()
    {
        try
        {
            throw new InvalidOperationException("boom");
        }
        catch (InvalidOperationException ex)
        {
            return ex;
        }
    }
}
