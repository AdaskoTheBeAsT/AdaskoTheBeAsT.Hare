using System;
using System.Buffers.Binary;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Threading;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Threading;

public sealed class PublishWindowTest
{
    [Fact]
    public async Task CompletesSingleMessagesOutOfOrderAsync()
    {
        var window = new PublishWindow(4);
        var first = PublishAsync(window, 1);
        var second = PublishAsync(window, 2);

        window.Complete(2).Should().BeTrue();
        await second;
        first.IsCompleted.Should().BeFalse();

        window.Complete(1).Should().BeTrue();
        await first;
        window.Complete(1).Should().BeFalse();
        window.Count.Should().Be(0);
    }

    [Fact]
    public async Task CompletesRangeAndFindsSparseKeysAsync()
    {
        var window = new PublishWindow(8);
        var tasks = new ulong[]
            {
                3,
                10,
                11,
                500,
            }.Select(key => PublishAsync(window, key))
            .ToArray();

        window.CompleteThrough(11).Should().Be(3);
        window.GetPendingKeys().Should().Equal(500UL);
        window.Complete(499).Should().BeFalse();
        window.CompleteAll([500UL], new PublishRejectedException("no")).Should().Be(1);

        await Task.WhenAll(tasks[..3]);
        await tasks[3].Invoking(t => t).Should().ThrowAsync<PublishRejectedException>();
    }

    [Fact]
    public async Task PlaceIsFreedOnlyByTheBrokerAnswerAsync()
    {
        var window = new PublishWindow(1);
        using var source = new CancellationTokenSource();
        var publish = PublishAsync(window, 1, source.Token);
        await source.CancelAsync();

        await publish.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        window.TryEnter().Should().BeFalse();

        window.Complete(1);
        window.TryEnter().Should().BeTrue();
    }

    [Fact]
    public async Task LateAnswerDoesNotCompleteTheNextUserOfThePooledOperationAsync()
    {
        var window = new PublishWindow(64);
        for (ulong key = 1; key < 2000; key += 2)
        {
            using var source = new CancellationTokenSource();
            var canceled = PublishAsync(window, key, source.Token);
            await source.CancelAsync();
            await canceled.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();

            var next = PublishAsync(window, key + 1);
            window.Complete(key);
            next.IsCompleted.Should().BeFalse();
            window.Complete(key + 1);
            await next.WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task BatchCompletesWithItsLastMessageOrFirstFailureAsync()
    {
        var window = new PublishWindow(8);
        var batch = PublishBatchAsync(window, 1, 3);
        window.Complete(1);
        window.Complete(2);
        batch.IsCompleted.Should().BeFalse();
        window.Complete(3);
        await batch;

        var failing = PublishBatchAsync(window, 4, 3);
        window.Complete(4, new PublishRejectedException("no"));
        await failing.Invoking(t => t).Should().ThrowAsync<PublishRejectedException>();
        window.CompleteThrough(6).Should().Be(2);
        window.Count.Should().Be(0);
    }

    [Fact]
    public async Task RollbackFreesThePlacesAsync()
    {
        var window = new PublishWindow(2);
        await window.EnterAsync(CancellationToken.None);
        await window.EnterAsync(CancellationToken.None);
        var publish = PendingPublish.Rent(2);
        lock (window.Gate)
        {
            window.Add(1, publish);
            window.Add(2, publish);
            window.Rollback(2);
        }

        publish.Discard();

        window.Count.Should().Be(0);
        window.TryEnter().Should().BeTrue();
        window.TryEnter().Should().BeTrue();
    }

    [Fact]
    public async Task FailureEndsPendingAndLaterCallsAsync()
    {
        var window = new PublishWindow(2);
        var pending = PublishAsync(window, 1);

        window.Fail(new PublishOutcomeUnknownException(), new ConnectionClosedException());

        await pending.Invoking(t => t).Should().ThrowAsync<PublishOutcomeUnknownException>();
        await window.Invoking(w => w.EnterAsync(CancellationToken.None).AsTask())
            .Should()
            .ThrowAsync<ConnectionClosedException>();
        window.Complete(1).Should().BeFalse();
    }

    [Fact]
    public async Task RejectsKeysThatDoNotIncreaseAsync()
    {
        var window = new PublishWindow(4);
        _ = PublishAsync(window, 5);

        var act = () => PublishAsync(window, 5);

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task SurvivesConcurrentPublishConfirmAndCancelAsync()
    {
        const int publishers = 8;
        const int perPublisher = 5000;
        var window = new PublishWindow(100);
        ulong nextKey = 0;
        using var stop = new CancellationTokenSource();
        var broker = Task.Run(async () =>
        {
            while (!stop.IsCancellationRequested)
            {
                foreach (var key in window.GetPendingKeys())
                {
                    window.Complete(key);
                }

                await Task.Yield();
            }
        });
        var succeeded = 0;
        var canceled = 0;
        await Task.WhenAll(
                Enumerable.Range(0, publishers)
                    .Select(publisher => Task.Run(async () =>
                    {
                        for (var i = 0; i < perPublisher; i++)
                        {
                            using var source = new CancellationTokenSource();
                            await window.EnterAsync(CancellationToken.None);
                            var publish = PendingPublish.Rent();
                            lock (window.Gate)
                            {
                                window.Add(++nextKey, publish);
                            }

                            var wait = publish.WaitAsync(source.Token);
                            if ((i + publisher) % 3 == 0)
                            {
                                await source.CancelAsync();
                            }

                            try
                            {
                                await wait;
                                Interlocked.Increment(ref succeeded);
                            }
                            catch (OperationCanceledException)
                            {
                                Interlocked.Increment(ref canceled);
                            }
                        }
                    })))
            .WaitAsync(TimeSpan.FromSeconds(60));
        await stop.CancelAsync();
        await broker;

        (succeeded + canceled).Should().Be(publishers * perPublisher);
        window.CompleteThrough(ulong.MaxValue);
        window.Count.Should().Be(0);
    }

    [Fact]
    public async Task AddsSequentialBatchAndCompletesBigEndianKeysAsync()
    {
        var window = new PublishWindow(16);
        var batch = PendingPublish.Rent(4);
        lock (window.Gate)
        {
            window.TryEnterManyLocked(4).Should().Be(4);
            window.AddSequential(firstKey: 10, count: 4, batch);
        }

        var single = PublishAsync(window, 14);
        var batchTask = batch.WaitAsync(CancellationToken.None).AsTask();
        var encoded = EncodeBigEndian(10, 11, 14, 12, 12, 13, 99);

        window.CompleteBigEndian(encoded).Should().Be(5);
        await Task.WhenAll(batchTask, single).WaitAsync(TimeSpan.FromSeconds(5));
        window.Count.Should().Be(0);
        window.HasPermits.Should().BeTrue();
    }

    [Fact]
    public void RejectsInvalidSequentialKeysAndMisalignedBigEndianBuffer()
    {
        var window = new PublishWindow(4);
        var first = PendingPublish.Rent(2);
        var second = PendingPublish.Rent(2);
        lock (window.Gate)
        {
            window.TryEnterManyLocked(4).Should().Be(4);
            window.AddSequential(firstKey: 10, count: 2, first);
            window.Invoking(w => w.AddSequential(firstKey: 11, count: 2, second))
                .Should()
                .Throw<InvalidOperationException>();
            window.Invoking(w => w.AddSequential(firstKey: ulong.MaxValue, count: 2, second))
                .Should()
                .Throw<InvalidOperationException>();
        }

        second.Discard();
        window.Invoking(w => w.CompleteBigEndian(new byte[7]))
            .Should()
            .Throw<ArgumentException>();
        window.CompleteBigEndian([]).Should().Be(0);
        window.CompleteBigEndian(EncodeBigEndian(10, 11)).Should().Be(2);
        first.WaitAsync(CancellationToken.None).IsCompletedSuccessfully.Should().BeTrue();
        window.Count.Should().Be(0);
    }

    [Fact]
    public async Task CompletesMoreKeysThanScratchCapacityInWavesAsync()
    {
        const int count = 1300;
        var window = new PublishWindow(count);
        var keys = new ulong[count];
        var tasks = new Task[count];
        for (var i = 0; i < count; i++)
        {
            keys[i] = (ulong)(i + 1);
            tasks[i] = PublishAsync(window, keys[i]);
        }

        window.HasPermits.Should().BeFalse();
        window.CompleteBigEndian(EncodeBigEndian(keys)).Should().Be(count);
        await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(5));
        window.Count.Should().Be(0);
        window.HasPermits.Should().BeTrue();
    }

    private static byte[] EncodeBigEndian(params ulong[] keys)
    {
        var buffer = new byte[keys.Length * sizeof(ulong)];
        for (var i = 0; i < keys.Length; i++)
        {
            BinaryPrimitives.WriteUInt64BigEndian(buffer.AsSpan(i * sizeof(ulong)), keys[i]);
        }

        return buffer;
    }

    private static Task PublishAsync(
        PublishWindow window,
        ulong key,
        CancellationToken cancellationToken = default)
    {
        window.TryEnter().Should().BeTrue();
        var publish = PendingPublish.Rent();
        lock (window.Gate)
        {
            window.Add(key, publish);
        }

        return publish.WaitAsync(cancellationToken).AsTask();
    }

    private static Task PublishBatchAsync(
        PublishWindow window,
        ulong firstKey,
        int count)
    {
        var publish = PendingPublish.Rent(count);
        for (var i = 0; i < count; i++)
        {
            window.TryEnter().Should().BeTrue();
            lock (window.Gate)
            {
                window.Add(firstKey + (ulong)i, publish);
            }
        }

        return publish.WaitAsync(CancellationToken.None).AsTask();
    }
}
