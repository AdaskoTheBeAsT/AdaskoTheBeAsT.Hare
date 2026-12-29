using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Threading;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Threading;

public sealed class AsyncSignalTest
{
    [Fact]
    public async Task SignalBeforeWaitIsRememberedOnceAsync()
    {
        var signal = new AsyncSignal();
        signal.Set();
        signal.Set();

        await signal.WaitAsync();
        var second = signal.WaitAsync();

        second.IsCompleted.Should().BeFalse();
        signal.Set();
        await second;
    }

    [Fact]
    public async Task SecondConcurrentWaitIsRejectedAsync()
    {
        var signal = new AsyncSignal();
        var first = signal.WaitAsync();
        var act = async () => await signal.WaitAsync();

        await act.Should().ThrowAsync<InvalidOperationException>();
        first.IsCompleted.Should().BeFalse();
    }

    [Fact]
    public async Task NoSignalIsLostUnderContentionAsync()
    {
        const int items = 200_000;
        var signal = new AsyncSignal();
        var produced = 0;
        var producer = Task.Run(() =>
        {
            for (var i = 0; i < items; i++)
            {
                Interlocked.Increment(ref produced);
                signal.Set();
            }
        });

        while (Volatile.Read(ref produced) < items)
        {
            await signal.WaitAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        }

        await producer;
        produced.Should().Be(items);
    }
}
