using System;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Connections;

public sealed class OutboundQueueTest
{
    [Fact]
    public void FailedFrameLeavesNoBytesBehind()
    {
        using var queue = new OutboundQueue(1000);
        queue.TryWrite(new TestFrame([1])).Should().BeTrue();

        var act = () => queue.TryWrite(new TestFrame([2], throws: true));

        act.Should().Throw<InvalidOperationException>();
        Take(queue).Should().Equal(0, 0, 0, 5, 1);
    }

    [Fact]
    public void MergesFramesOfOneSource()
    {
        using var queue = new OutboundQueue(1000);
        var source = new object();
        queue.TryWriteCoalesced(new TestFrame([1], source));
        queue.TryWriteCoalesced(new TestFrame([2], source));
        var failing = () => queue.TryWriteCoalesced(new TestFrame([3], source, throws: true));
        failing.Should().Throw<InvalidOperationException>();
        queue.TryWriteCoalesced(new TestFrame([4], new object()));
        queue.TryWriteCoalesced(new TestFrame([5], source));

        Take(queue).Should().Equal(0, 0, 0, 6, 1, 2, 0, 0, 0, 5, 4, 0, 0, 0, 5, 5);
    }

    [Fact]
    public void DoesNotMergeAcrossOtherFramesOrSwaps()
    {
        using var queue = new OutboundQueue(1000);
        var source = new object();
        queue.TryWriteCoalesced(new TestFrame([1], source));
        queue.TryWrite(new TestFrame([9]));
        queue.TryWriteCoalesced(new TestFrame([2], source));
        Take(queue).Should().Equal(0, 0, 0, 5, 1, 0, 0, 0, 5, 9, 0, 0, 0, 5, 2);

        queue.TryWriteCoalesced(new TestFrame([3], source));
        Take(queue).Should().Equal(0, 0, 0, 5, 3);
    }

    [Fact]
    public void NothingFollowsTheLastFrame()
    {
        using var queue = new OutboundQueue(1000);
        queue.TryWriteLast(new TestFrame([1])).Should().BeTrue();
        queue.TryWrite(new TestFrame([2])).Should().BeFalse();
        queue.TryWriteLast(new TestFrame([3])).Should().BeFalse();
        queue.TryWriteCoalesced(new TestFrame([4])).Should().BeFalse();

        Take(queue).Should().Equal(0, 0, 0, 5, 1);
        queue.TryTake(out var rest).Should().BeFalse();
        rest.IsEmpty.Should().BeTrue();
    }

    [Fact]
    public async Task WritersWaitAboveTheHighWaterMarkAsync()
    {
        using var queue = new OutboundQueue(100);
        queue.TryWrite(new TestFrame(new byte[200]));
        var waiters = Enumerable.Range(0, 3)
            .Select(_ => queue.WaitForCapacityAsync(CancellationToken.None).AsTask())
            .ToArray();
        waiters.Should().NotContain(t => t.IsCompleted);

        Take(queue);

        await Task.WhenAll(waiters).WaitAsync(TimeSpan.FromSeconds(5));
        queue.WaitForCapacityAsync(CancellationToken.None).IsCompletedSuccessfully.Should().BeTrue();
    }

    [Fact]
    public async Task ClosingReleasesWaitingWritersAsync()
    {
        using var queue = new OutboundQueue(100);
        queue.TryWrite(new TestFrame(new byte[200]));
        using var source = new CancellationTokenSource();
        var canceled = queue.WaitForCapacityAsync(source.Token).AsTask();
        var waiter = queue.WaitForCapacityAsync(CancellationToken.None).AsTask();
        await source.CancelAsync();
        await canceled.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();

        queue.Fail();

        await waiter.WaitAsync(TimeSpan.FromSeconds(5));
        queue.TryTake(out _).Should().BeFalse();
    }

    [Fact]
    public async Task ACanceledWriterDoesNotBlockTheNextOneAsync()
    {
        using var queue = new OutboundQueue(100);
        queue.TryWrite(new TestFrame(new byte[200]));
        using var source = new CancellationTokenSource();
        var canceled = Enumerable.Range(0, 2)
            .Select(_ => queue.WaitForCapacityAsync(source.Token).AsTask())
            .ToArray();
        var waiter = queue.WaitForCapacityAsync(CancellationToken.None).AsTask();

        await source.CancelAsync();

        foreach (var task in canceled)
        {
            await task.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        }

        waiter.IsCompleted.Should().BeFalse();
        Take(queue);
        await waiter.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public void SteadyBurstsAboveHighWaterMarkDoNotReallocate()
    {
        const int highWaterMark = 1024 * 1024;
        using var queue = new OutboundQueue(highWaterMark);
        var chunk = new byte[128 * 1024];

        // Warm up both filling and flushing buffers past the high-water mark.
        var firstBuffer = WriteBurstAndTakeArray(queue, chunk, 9);
        var secondBuffer = WriteBurstAndTakeArray(queue, chunk, 9);
        secondBuffer.Should().NotBeSameAs(firstBuffer);

        for (var round = 0; round < 20; round++)
        {
            var expected = (round & 1) == 0 ? firstBuffer : secondBuffer;
            WriteBurstAndTakeArray(queue, chunk, 9).Should().BeSameAs(expected);
        }
    }

    [Fact]
    public void OutboundFlushCombineMergesSignalAndMaximumBytes()
    {
        var combined = new OutboundFlush(ShouldSignal: false, QueuedBytes: 120)
            .Combine(new OutboundFlush(ShouldSignal: true, QueuedBytes: 64))
            .Combine(new OutboundFlush(ShouldSignal: false, QueuedBytes: 512));

        combined.ShouldSignal.Should().BeTrue();
        combined.QueuedBytes.Should().Be(512);
        combined.IsPending.Should().BeTrue();
        default(OutboundFlush).IsPending.Should().BeFalse();
    }

    [Fact]
    public void DirectWriteCyclePreservesOrderAndTransitionsWriterState()
    {
        using var queue = new OutboundQueue(1000);
        queue.IsWriterIdle.Should().BeFalse();

        // Write loop becomes idle once it sees an empty queue.
        queue.TryTakeForLoop(out var initial, out _, out var hasHandoff).Should().BeTrue();
        initial.IsEmpty.Should().BeTrue();
        hasHandoff.Should().BeFalse();
        queue.IsWriterIdle.Should().BeTrue();

        queue.TryEnqueue(new TestFrame([1, 2, 3, 4]), out var flush).Should().BeTrue();
        flush.ShouldSignal.Should().BeTrue();
        flush.QueuedBytes.Should().Be(8);

        queue.TryStartDirectWrite(minimumBytes: 16, out _).Should().BeFalse();
        queue.TryStartDirectWrite(minimumBytes: 8, out var direct).Should().BeTrue();
        queue.IsWriterIdle.Should().BeFalse();
        direct.ToArray().Should().Equal(0, 0, 0, 8, 1, 2, 3, 4);

        // While the caller owns the writer, the write loop must park without exiting.
        queue.TryTakeForLoop(out var duringDirect, out _, out _).Should().BeTrue();
        duringDirect.IsEmpty.Should().BeTrue();

        // Queue another frame while direct write is active: no redundant signal is requested.
        queue.TryEnqueue(new TestFrame([9]), out var whileDirect).Should().BeTrue();
        whileDirect.ShouldSignal.Should().BeFalse();
        queue.TryContinueOrCompleteDirectWrite(allowContinue: true, out var next).Should().BeTrue();
        next.ToArray().Should().Equal(0, 0, 0, 5, 9);

        queue.TryContinueOrCompleteDirectWrite(allowContinue: true, out var done).Should().BeFalse();
        done.IsEmpty.Should().BeTrue();
        queue.IsWriterIdle.Should().BeTrue();

        // Once the write loop owns the writer, enqueuing into an empty buffer does not request a redundant signal.
        queue.TryEnqueue(new TestFrame([7]), out var beforeLoop).Should().BeTrue();
        beforeLoop.ShouldSignal.Should().BeTrue();
        queue.TryTakeForLoop(out _, out _, out _).Should().BeTrue();
        queue.IsWriterIdle.Should().BeFalse();
        queue.TryEnqueue(new TestFrame([8]), out var whileLoop).Should().BeTrue();
        whileLoop.ShouldSignal.Should().BeFalse();
    }

    private static byte[] WriteBurstAndTakeArray(
        OutboundQueue queue,
        byte[] chunk,
        int frames)
    {
        for (var i = 0; i < frames; i++)
        {
            queue.TryWrite(new TestFrame(chunk)).Should().BeTrue();
        }

        queue.TryTake(out var pending).Should().BeTrue();
        MemoryMarshal.TryGetArray(pending, out var segment).Should().BeTrue();
        return segment.Array!;
    }

    private static byte[] Take(OutboundQueue queue)
    {
        queue.TryTake(out var pending).Should().BeTrue();
        return pending.ToArray();
    }
}
