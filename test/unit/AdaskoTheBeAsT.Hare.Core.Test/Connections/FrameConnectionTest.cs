using System;
using System.Buffers.Binary;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Connections;

public sealed class FrameConnectionTest
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(5000)]
    [InlineData(1_000_000)]
    public async Task ReadsFramesFromPacketsOfAnySizeAsync(int packetSize)
    {
        var transport = new InMemoryTransport();
        var options = new FrameConnectionOptions
        {
            ReceiveBufferSize = 4096,
            MaxFrameLength = 100_000,
        };
        await using var connection = new FrameConnection(transport, options, TimeProvider.System);
        var protocol = new RecordingProtocol(connection);
        connection.Start(protocol);
        var random = new Random(packetSize);
        var sizes = packetSize == 1
            ? new[]
            {
                0,
                1,
                3,
                200,
            }
            : [0, 1, 70_000, 3, 4090, 4092, 4093, 20_000, 7];
        var payloads = sizes.Select(size =>
            {
                var payload = new byte[size];
                random.NextBytes(payload);
                return payload;
            })
            .ToArray();
        var stream = payloads.SelectMany(p => TestFrame.Encode(p)).ToArray();

        foreach (var packet in stream.Chunk(packetSize))
        {
            transport.Broker.Send(packet);
        }

        await Eventually.TrueAsync(() => protocol.Payloads.Count == payloads.Length, "all frames arrived");
        protocol.Payloads.Zip(payloads).Should().OnlyContain(pair => pair.First.SequenceEqual(pair.Second));
    }

    [Fact]
    public async Task RetainedFramesKeepTheirDataAsync()
    {
        var transport = new InMemoryTransport();
        var options = new FrameConnectionOptions
        {
            ReceiveBufferSize = 4096,
        };
        await using var connection = new FrameConnection(transport, options, TimeProvider.System);
        var frames = new System.Collections.Concurrent.ConcurrentQueue<Core.Buffers.ReceivedFrame>();
        var protocol = new RecordingProtocol(connection)
        {
            OnFrame = frame =>
            {
                frame.Block.Retain();
                frames.Enqueue(frame);
                return ValueTask.CompletedTask;
            },
        };
        connection.Start(protocol);

        for (var i = 0; i < 200; i++)
        {
            transport.Broker.Send(TestFrame.Encode(Enumerable.Repeat((byte)i, 100).ToArray()));
        }

        await Eventually.TrueAsync(() => frames.Count == 200, "all frames arrived");
        var index = 0;
        foreach (var frame in frames)
        {
            frame.Span[4..].ToArray().Should().OnlyContain(b => b == (byte)index);
            frame.Block.Release();
            index++;
        }
    }

    [Theory]
    [InlineData(3u)]
    [InlineData(70_000u)]
    [InlineData(uint.MaxValue)]
    public async Task InvalidLengthClosesTheConnectionAsync(uint length)
    {
        var transport = new InMemoryTransport();
        await using var connection = Start(transport, out var protocol);
        var header = new byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(header, length);

        transport.Broker.Send(header);

        await connection.Completion.WaitAsync(Timeout);
        connection.CloseReason.Should().BeOfType<HareProtocolException>();
        protocol.Terminations.Should().Be(1);
        transport.IsDisposed.Should().BeTrue();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(6)]
    public async Task BrokerCloseEndsTheConnectionAsync(int partialBytes)
    {
        var transport = new InMemoryTransport();
        await using var connection = Start(transport, out var protocol);
        transport.Broker.Send(TestFrame.Encode([1, 2, 3, 4]).AsSpan(0, partialBytes));
        transport.Broker.Close();

        await connection.Completion.WaitAsync(Timeout);

        connection.CloseReason.Should()
            .BeOfType<ConnectionClosedException>()
            .Which.IsClientInitiated.Should()
            .BeFalse();
        protocol.TerminationReason.Should().BeSameAs(connection.CloseReason);
        connection.TryWrite(new TestFrame([1])).Should().BeFalse();
        connection.Invoking(c => c.Write(new TestFrame([1]))).Should().Throw<ConnectionClosedException>();
    }

    [Fact]
    public async Task HandlerExceptionClosesTheConnectionAsync()
    {
        var transport = new InMemoryTransport();
        await using var connection = Start(transport, out var protocol);
        protocol.OnFrame = _ => throw new InvalidOperationException("boom");

        transport.Broker.Send(TestFrame.Encode([1]));

        await connection.Completion.WaitAsync(Timeout);
        connection.CloseReason!.InnerException.Should().BeOfType<InvalidOperationException>();
    }

    [Fact]
    public async Task DisposeReleasesEverythingWhileWritesAndHandlersAreStuckAsync()
    {
        var transport = new InMemoryTransport();
        var never = new TaskCompletionSource();
        transport.BlockWritesUntil(never.Task);
        var connection = Start(transport, out var protocol);
        connection.Write(new TestFrame([1]));

        await Task.WhenAll(Enumerable.Range(0, 5).Select(_ => connection.DisposeAsync().AsTask())).WaitAsync(Timeout);

        connection.Completion.IsCompletedSuccessfully.Should().BeTrue();
        transport.IsDisposed.Should().BeTrue();
        protocol.Terminations.Should().Be(1);
        connection.CloseReason.Should().BeOfType<ConnectionClosedException>().Which.IsClientInitiated.Should().BeTrue();
    }

    [Fact]
    public async Task DisposeWithoutStartReleasesTheTransportAsync()
    {
        var transport = new InMemoryTransport();
        var connection = new FrameConnection(transport, new FrameConnectionOptions(), TimeProvider.System);

        await connection.DisposeAsync().AsTask().WaitAsync(Timeout);

        transport.IsDisposed.Should().BeTrue();
    }

    [Fact]
    public async Task CloseAfterFlushSendsQueuedFramesFirstAsync()
    {
        var transport = new InMemoryTransport();
        var release = new TaskCompletionSource();
        transport.BlockWritesUntil(release.Task);
        await using var connection = Start(transport, out var protocol);
        connection.Write(new TestFrame([1]));
        connection.TryWriteLast(new TestFrame([2])).Should().BeTrue();

        connection.CloseAfterFlush(new HareException("closed by broker"), Timeout);

        protocol.Terminations.Should().Be(1);
        connection.IsOpen.Should().BeFalse();
        connection.Completion.IsCompleted.Should().BeFalse();
        release.SetResult();
        (await transport.Broker.ReadExactlyAsync(10, CancellationToken.None))
            .Should()
            .Equal(0, 0, 0, 5, 1, 0, 0, 0, 5, 2);
        await connection.Completion.WaitAsync(Timeout);
    }

    [Fact]
    public async Task CloseAfterFlushClosesAtOnceWhenTheOutputWasSentAsync()
    {
        var transport = new InMemoryTransport();
        await using var connection = Start(transport, out _);
        connection.TryWriteLast(new TestFrame([2]));
        await transport.Broker.ReadExactlyAsync(5, CancellationToken.None);

        connection.CloseAfterFlush(new HareException("closed by broker"), TimeSpan.FromHours(1));

        await connection.Completion.WaitAsync(Timeout);
        transport.IsDisposed.Should().BeTrue();
    }

    [Fact]
    public async Task CloseAfterFlushGivesUpAfterItsTimeoutAsync()
    {
        var time = new FakeTimeProvider();
        var transport = new InMemoryTransport();
        transport.BlockWritesUntil(new TaskCompletionSource().Task);
        await using var connection = Start(transport, out _, time);
        connection.Write(new TestFrame([1]));

        connection.CloseAfterFlush(new HareException("closed by broker"), TimeSpan.FromSeconds(5));
        time.Advance(TimeSpan.FromSeconds(4));
        connection.Completion.IsCompleted.Should().BeFalse();
        time.Advance(TimeSpan.FromSeconds(1));

        await connection.Completion.WaitAsync(Timeout, TimeProvider.System);
    }

    [Fact]
    public async Task SilentPeerIsDetectedBetweenOneAndAHalfAndTwoIntervalsAsync()
    {
        var time = new FakeTimeProvider();
        var transport = new InMemoryTransport();
        await using var connection = Start(transport, out _, time);
        var interval = TimeSpan.FromSeconds(60);
        connection.StartHeartbeat(interval / 2, interval * 1.5);

        var elapsed = await AdvanceUntilClosedAsync(connection, time, TimeSpan.FromSeconds(200));

        connection.CloseReason.Should().BeOfType<HeartbeatTimeoutException>();
        elapsed.Should().BeGreaterThan(TimeSpan.FromSeconds(90)).And.BeLessThanOrEqualTo(TimeSpan.FromSeconds(121));
    }

    [Fact]
    public async Task HeartbeatsAreSentWhileIdleAsync()
    {
        var time = new FakeTimeProvider();
        var transport = new InMemoryTransport();
        await using var connection = Start(transport, out var protocol, time);
        connection.StartHeartbeat(TimeSpan.FromSeconds(30), TimeSpan.Zero);

        for (var i = 1; i <= 4; i++)
        {
            time.Advance(TimeSpan.FromSeconds(30));
            var heartbeat = await transport.Broker.ReadExactlyAsync(4, CancellationToken.None)
                .WaitAsync(Timeout, TimeProvider.System);
            heartbeat.Should().Equal(0, 0, 0, 4);
            protocol.Heartbeats.Should().Be(i);
        }

        connection.IsOpen.Should().BeTrue();
    }

    [Fact]
    public async Task PausedReaderIsNotADeadPeerAsync()
    {
        var time = new FakeTimeProvider();
        var transport = new InMemoryTransport();
        await using var connection = Start(transport, out var protocol, time);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        protocol.OnFrame = _ => new ValueTask(release.Task);
        transport.Broker.Send(TestFrame.Encode([1]));
        await Eventually.TrueAsync(() => !protocol.Payloads.IsEmpty, "the frame arrived");
        connection.StartHeartbeat(TimeSpan.Zero, TimeSpan.FromSeconds(10));
        await Task.Delay(50, CancellationToken.None);

        await AdvanceUntilClosedAsync(connection, time, TimeSpan.FromSeconds(100));
        connection.IsOpen.Should().BeTrue();

        release.SetResult();
        transport.Broker.Send(TestFrame.Encode([2]));
        await Eventually.TrueAsync(() => protocol.Payloads.Count == 2, "the reader went on");
        connection.IsOpen.Should().BeTrue();
    }

    [Fact(
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    public async Task WritesAndReadsDoNotAllocatePerFrameAsync()
    {
        var transport = new LoopbackTransport();
        await using var connection = new FrameConnection(transport, new FrameConnectionOptions(), TimeProvider.System);
        var protocol = new CountingProtocol();
        connection.Start(protocol);
        var payload = new byte[100];
        var expected = 0;

        var bytes = await AllocationMeter.MeasureAsync(
            async () =>
            {
                expected += 1000;
                for (var i = 0; i < 1000; i++)
                {
                    connection.Write(new TestFrame(payload));
                }

                while (protocol.Count < expected)
                {
                    await Task.Yield();
                }
            },
            warmup: 200,
            runs: 100);

        (bytes / 1000).Should().BeLessThan(1, "frames must not allocate one by one");
    }

    private static FrameConnection Start(
        InMemoryTransport transport,
        out RecordingProtocol protocol,
        TimeProvider? timeProvider = null)
    {
        var connection = new FrameConnection(
            transport,
            new FrameConnectionOptions(),
            timeProvider ?? TimeProvider.System);
        protocol = new RecordingProtocol(connection);
        connection.Start(protocol);
        return connection;
    }

    private static async Task<TimeSpan> AdvanceUntilClosedAsync(
        FrameConnection connection,
        FakeTimeProvider time,
        TimeSpan limit)
    {
        var step = TimeSpan.FromSeconds(1);
        var elapsed = TimeSpan.Zero;
        while (connection.IsOpen
               && elapsed < limit)
        {
            time.Advance(step);
            elapsed += step;
            await Task.Delay(2);
        }

        return elapsed;
    }
}
