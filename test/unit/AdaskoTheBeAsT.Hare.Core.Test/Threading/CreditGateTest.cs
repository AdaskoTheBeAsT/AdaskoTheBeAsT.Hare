using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Threading;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Threading;

public sealed class CreditGateTest
{
    [Fact]
    public async Task GrantsInOrderAsync()
    {
        var gate = new CreditGate(1);
        gate.TryTake().Should().BeTrue();
        gate.TryTake().Should().BeFalse();
        var first = gate.TakeAsync(CancellationToken.None).AsTask();
        var second = gate.TakeAsync(CancellationToken.None).AsTask();

        gate.Release();
        await first.WaitAsync(TimeSpan.FromSeconds(5));
        second.IsCompleted.Should().BeFalse();

        gate.Release();
        await second.WaitAsync(TimeSpan.FromSeconds(5));
        gate.Available.Should().Be(0);
    }

    [Fact]
    public async Task OneWaiterCanTakeManyCreditsAsync()
    {
        var gate = new CreditGate(3);
        (await gate.TakeUpToAsync(2, CancellationToken.None)).Should().Be(2);
        (await gate.TakeUpToAsync(5, CancellationToken.None)).Should().Be(1);
        var many = gate.TakeUpToAsync(5, CancellationToken.None).AsTask();
        var one = gate.TakeAsync(CancellationToken.None).AsTask();
        var rest = gate.TakeUpToAsync(5, CancellationToken.None).AsTask();

        gate.Release(4);
        (await many.WaitAsync(TimeSpan.FromSeconds(5))).Should().Be(4);
        one.IsCompleted.Should().BeFalse();

        gate.Release(9);
        await one.WaitAsync(TimeSpan.FromSeconds(5));
        (await rest.WaitAsync(TimeSpan.FromSeconds(5))).Should().Be(5);
        gate.Available.Should().Be(3);
    }

    [Fact]
    public async Task TakingManyCreditsCanFailLikeTakingOneAsync()
    {
        var gate = new CreditGate(0);
        using var source = new CancellationTokenSource();
        var canceled = gate.TakeUpToAsync(5, source.Token).AsTask();
        var waiting = gate.TakeUpToAsync(5, CancellationToken.None).AsTask();
        await source.CancelAsync();
        await canceled.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        await gate.Invoking(g => g.TakeUpToAsync(5, source.Token).AsTask())
            .Should()
            .ThrowAsync<OperationCanceledException>();
        await gate.Invoking(g => g.TakeUpToAsync(0, CancellationToken.None).AsTask())
            .Should()
            .ThrowAsync<ArgumentOutOfRangeException>();

        gate.Fail(new ConnectionClosedException("gone"));

        await waiting.Invoking(t => t).Should().ThrowAsync<ConnectionClosedException>();
        await gate.Invoking(g => g.TakeUpToAsync(5, CancellationToken.None).AsTask())
            .Should()
            .ThrowAsync<ConnectionClosedException>();
    }

    [Fact]
    public async Task CanceledWaiterDoesNotUseCreditAsync()
    {
        var gate = new CreditGate(0);
        using var source = new CancellationTokenSource();
        var canceled = gate.TakeAsync(source.Token).AsTask();
        var next = gate.TakeAsync(CancellationToken.None).AsTask();

        await source.CancelAsync();
        var act = async () => await canceled;
        (await act.Should().ThrowAsync<OperationCanceledException>()).Which.CancellationToken.Should().Be(source.Token);

        gate.Release();
        await next.WaitAsync(TimeSpan.FromSeconds(5));
        gate.Available.Should().Be(0);
    }

    [Fact]
    public async Task FailureReachesCurrentAndLaterCallersAsync()
    {
        var gate = new CreditGate(0);
        var waiting = gate.TakeAsync(CancellationToken.None).AsTask();

        gate.Fail(new ConnectionClosedException("gone"));
        gate.Release();

        await waiting.Invoking(t => t).Should().ThrowAsync<ConnectionClosedException>();
        await gate.Invoking(g => g.TakeAsync(CancellationToken.None).AsTask())
            .Should()
            .ThrowAsync<ConnectionClosedException>();
        gate.Invoking(g => g.TryTake()).Should().Throw<ConnectionClosedException>();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public async Task NeverGrantsMoreThanItHasUnderContentionAsync(int maximum)
    {
        const int limit = 7;
        var gate = new CreditGate(limit);
        var current = 0;
        var highest = 0;
        var workers = Enumerable.Range(0, 16)
            .Select(worker => Task.Run(async () =>
            {
                for (var i = 0; i < 2000; i++)
                {
                    using var source = new CancellationTokenSource();
                    if ((i + worker) % 5 == 0)
                    {
                        source.CancelAfter(TimeSpan.FromMicroseconds(1));
                    }

                    int taken;
                    try
                    {
                        taken = await gate.TakeUpToAsync(maximum, source.Token);
                    }
                    catch (OperationCanceledException)
                    {
                        continue;
                    }

                    var now = Interlocked.Add(ref current, taken);
                    InterlockedMax(ref highest, now);
                    await Task.Yield();
                    Interlocked.Add(ref current, -taken);
                    gate.Release(taken);
                }
            }));

        await Task.WhenAll(workers).WaitAsync(TimeSpan.FromSeconds(60));

        highest.Should().BeLessThanOrEqualTo(limit);
        gate.Available.Should().Be(limit);
    }

    private static void InterlockedMax(
        ref int target,
        int value)
    {
        var seen = Volatile.Read(ref target);
        while (value > seen)
        {
            var previous = Interlocked.CompareExchange(ref target, value, seen);
            if (previous == seen)
            {
                return;
            }

            seen = previous;
        }
    }
}
