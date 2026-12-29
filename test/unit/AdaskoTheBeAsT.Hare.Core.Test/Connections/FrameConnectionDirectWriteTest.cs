using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Connections;

public sealed class FrameConnectionDirectWriteTest
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task DirectWriteRunsSynchronouslyOnCallerThreadWhenIdleAsync()
    {
        ScriptedWriteTransport? transport = null;
        transport = new ScriptedWriteTransport((
            buffer,
            _) =>
        {
            transport!.RecordWritten(buffer.Span);
            return ValueTask.FromResult(buffer.Length);
        });
        await using var connection = Start(transport, directWriteThreshold: 8);
        await WaitUntilIdleAsync(connection, transport);

        var callerThread = Environment.CurrentManagedThreadId;
        var payload = Enumerable.Range(1, 16).Select(i => (byte)i).ToArray();
        var flush = connection.Enqueue(new TestFrame(payload));
        connection.FlushOutput(flush);

        transport.WriteThreadIds.TryDequeue(out var directThread).Should().BeTrue();
        directThread.Should().Be(callerThread);
        transport.GetWrittenBytes().Should().Equal(TestFrame.Encode(payload));
    }

    [Fact]
    public async Task DirectWriteCompletesPartialSynchronousWritesInOrderAsync()
    {
        ScriptedWriteTransport? transport = null;
        transport = new ScriptedWriteTransport((
            buffer,
            _) =>
        {
            var chunk = Math.Min(3, buffer.Length);
            transport!.RecordWritten(buffer.Span[..chunk]);
            return ValueTask.FromResult(chunk);
        });
        await using var connection = Start(transport, directWriteThreshold: 8);
        await WaitUntilIdleAsync(connection, transport);

        var payload = Enumerable.Range(1, 15).Select(i => (byte)i).ToArray();
        var flush = connection.Enqueue(new TestFrame(payload));
        connection.FlushOutput(flush);

        transport.WriteCallCount.Should().BeGreaterThan(2);
        transport.GetWrittenBytes().Should().Equal(TestFrame.Encode(payload));
    }

    [Fact]
    public async Task DirectWriteHandsOffIncompleteWriteToWriteLoopAsync()
    {
        var pending = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        ReadOnlyMemory<byte> firstBuffer = default;
        ScriptedWriteTransport? transport = null;
        transport = new ScriptedWriteTransport((
            buffer,
            call) =>
        {
            if (call == 1)
            {
                firstBuffer = buffer.ToArray();
                return new ValueTask<int>(pending.Task);
            }

            transport!.RecordWritten(buffer.Span);
            return ValueTask.FromResult(buffer.Length);
        });
        await using var connection = Start(transport, directWriteThreshold: 8);
        await WaitUntilIdleAsync(connection, transport);

        var firstPayload = Enumerable.Range(1, 12).Select(i => (byte)i).ToArray();
        var secondPayload = Enumerable.Range(50, 10).Select(i => (byte)i).ToArray();

        // FlushOutput must return immediately when WriteAsync goes async.
        var flush = connection.Enqueue(new TestFrame(firstPayload));
        connection.FlushOutput(flush);
        transport.WriteCallCount.Should().Be(1);

        // Queue a second frame while the handed-off write is still pending.
        connection.Write(new TestFrame(secondPayload));

        transport.RecordWritten(firstBuffer.Span[..5]);
        pending.SetResult(5);

        var expected = TestFrame.Encode(firstPayload).Concat(TestFrame.Encode(secondPayload)).ToArray();
        await Eventually.TrueAsync(
            () => transport.GetWrittenBytes().Length == expected.Length,
            "the write loop finished the handed-off write and the queued frame");
        transport.GetWrittenBytes().Should().Equal(expected);
    }

    [Fact]
    public async Task DirectWriteHandlesFaultedValueTaskByClosingConnectionAsync()
    {
        var transport = new ScriptedWriteTransport((
            _,
            _) => ValueTask.FromException<int>(new IOException("broken pipe")));
        await using var connection = Start(transport, directWriteThreshold: 8);
        await WaitUntilIdleAsync(connection, transport);

        var flush = connection.Enqueue(new TestFrame(new byte[16]));
        connection.FlushOutput(flush);

        await connection.Completion.WaitAsync(Timeout);
        connection.CloseReason.Should().BeOfType<ConnectionClosedException>();
        transport.IsDisposed.Should().BeTrue();
        transport.DisposedDuringActiveWrite.Should().BeFalse();
    }

    [Fact]
    public async Task DirectWriteHandlesSynchronousThrowByClosingConnectionAsync()
    {
        var transport = new ScriptedWriteTransport((
            _,
            _) => throw new IOException("sync failure"));
        await using var connection = Start(transport, directWriteThreshold: 8);
        await WaitUntilIdleAsync(connection, transport);

        var flush = connection.Enqueue(new TestFrame(new byte[16]));
        connection.FlushOutput(flush);

        await connection.Completion.WaitAsync(Timeout);
        connection.CloseReason.Should().BeOfType<ConnectionClosedException>();
        transport.IsDisposed.Should().BeTrue();
        transport.DisposedDuringActiveWrite.Should().BeFalse();
    }

    [Fact]
    public async Task CloseAfterFlushWaitsForInFlightDirectWriteAndDrainsRemainingFramesAsync()
    {
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        ScriptedWriteTransport? transport = null;
        transport = new ScriptedWriteTransport((
            buffer,
            call) =>
        {
            if (call == 1)
            {
                entered.Set();
                release.Wait(Timeout).Should().BeTrue();
            }

            transport!.RecordWritten(buffer.Span);
            return ValueTask.FromResult(buffer.Length);
        });
        await using var connection = Start(transport, directWriteThreshold: 8);
        await WaitUntilIdleAsync(connection, transport);

        var firstPayload = Enumerable.Range(1, 12).Select(i => (byte)i).ToArray();
        var lastPayload = Enumerable.Range(20, 4).Select(i => (byte)i).ToArray();
        var directTask = Task.Run(() =>
        {
            var flush = connection.Enqueue(new TestFrame(firstPayload));
            connection.FlushOutput(flush);
        });

        entered.Wait(Timeout).Should().BeTrue();
        connection.TryWriteLast(new TestFrame(lastPayload)).Should().BeTrue();
        connection.CloseAfterFlush(new HareException("closing"), Timeout);

        connection.Completion.IsCompleted.Should().BeFalse();
        transport.IsDisposed.Should().BeFalse();

        release.Set();
        await directTask.WaitAsync(Timeout);
        await connection.Completion.WaitAsync(Timeout);

        transport.IsDisposed.Should().BeTrue();
        transport.DisposedDuringActiveWrite.Should().BeFalse();
        transport.GetWrittenBytes()
            .Should()
            .Equal(TestFrame.Encode(firstPayload).Concat(TestFrame.Encode(lastPayload)));
    }

    [Fact]
    public async Task DisposeWaitsForInFlightDirectWriteBeforeDisposingTransportAsync()
    {
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        ScriptedWriteTransport? transport = null;
        transport = new ScriptedWriteTransport((
            buffer,
            call) =>
        {
            if (call == 1)
            {
                entered.Set();
                release.Wait(Timeout).Should().BeTrue();
            }

            transport!.RecordWritten(buffer.Span);
            return ValueTask.FromResult(buffer.Length);
        });
        var connection = Start(transport, directWriteThreshold: 8);
        await WaitUntilIdleAsync(connection, transport);

        var directTask = Task.Run(() =>
        {
            var flush = connection.Enqueue(new TestFrame(new byte[16]));
            connection.FlushOutput(flush);
        });

        entered.Wait(Timeout).Should().BeTrue();
        var disposeTask = connection.DisposeAsync().AsTask();
        await Task.Delay(30);
        disposeTask.IsCompleted.Should().BeFalse();
        transport.IsDisposed.Should().BeFalse();

        release.Set();
        await Task.WhenAll(directTask, disposeTask).WaitAsync(Timeout);
        transport.IsDisposed.Should().BeTrue();
        transport.DisposedDuringActiveWrite.Should().BeFalse();
    }

    [Fact]
    public async Task DirectWriteRespectsMaxPassLimitAndHandsOffToWriteLoopAsync()
    {
        FrameConnection? connection = null;
        ScriptedWriteTransport? transport = null;
        var secondPayload = new byte[]
        {
            10,
            11,
            12,
            13,
        };
        var thirdPayload = new byte[]
        {
            20,
            21,
            22,
            23,
        };
        transport = new ScriptedWriteTransport((
            buffer,
            call) =>
        {
            transport!.RecordWritten(buffer.Span);
            if (call == 1)
            {
                _ = connection!.Enqueue(new TestFrame(secondPayload));
            }
            else if (call == 2)
            {
                _ = connection!.Enqueue(new TestFrame(thirdPayload));
            }

            return ValueTask.FromResult(buffer.Length);
        });
        connection = Start(transport, directWriteThreshold: 8, maxDirectWritePasses: 2);
        await using (connection)
        {
            await WaitUntilIdleAsync(connection, transport);

            var firstPayload = Enumerable.Range(1, 12).Select(i => (byte)i).ToArray();
            var flush = connection.Enqueue(new TestFrame(firstPayload));
            connection.FlushOutput(flush);

            var expected = TestFrame.Encode(firstPayload)
                .Concat(TestFrame.Encode(secondPayload))
                .Concat(TestFrame.Encode(thirdPayload))
                .ToArray();
            await Eventually.TrueAsync(
                () => transport.GetWrittenBytes().Length == expected.Length,
                "the write loop sent the frame queued after the direct pass limit");
            transport.WriteCallCount.Should().Be(3);
            transport.GetWrittenBytes().Should().Equal(expected);
        }
    }

    [Fact]
    public async Task DirectWriteReleasesWaitingCapacityCallersAsync()
    {
        ScriptedWriteTransport? transport = null;
        transport = new ScriptedWriteTransport((
            buffer,
            _) =>
        {
            transport!.RecordWritten(buffer.Span);
            return ValueTask.FromResult(buffer.Length);
        });
        var options = new FrameConnectionOptions
        {
            OutputHighWaterMark = 4096,
        };
        await using var connection = new FrameConnection(
            transport,
            options,
            TimeProvider.System,
            directWriteThreshold: 4096);
        connection.Start(new RecordingProtocol(connection));
        await WaitUntilIdleAsync(connection, transport);

        var flush = connection.Enqueue(new TestFrame(new byte[5000]));
        var capacityWait = connection.WaitForCapacityAsync(CancellationToken.None).AsTask();
        capacityWait.IsCompleted.Should().BeFalse();

        connection.FlushOutput(flush);

        await capacityWait.WaitAsync(Timeout);
        connection.HasCapacity.Should().BeTrue();
    }

    [Fact]
    public async Task FollowUpSmallEnqueuesDoNotHijackDirectWriteFromWriteLoopAsync()
    {
        ScriptedWriteTransport? transport = null;
        transport = new ScriptedWriteTransport((
            buffer,
            _) =>
        {
            transport!.RecordWritten(buffer.Span);
            return ValueTask.FromResult(buffer.Length);
        });
        await using var connection = Start(transport, directWriteThreshold: 12);
        await WaitUntilIdleAsync(connection, transport);

        var firstPayload = new byte[]
        {
            1,
            2,
        };
        var secondPayload = new byte[]
        {
            3,
            4,
            5,
            6,
            7,
            8,
        };

        // First small enqueue takes the empty buffer (6 bytes < 12) and requests a write-loop signal;
        // the second crosses the threshold (16 bytes >= 12) with ShouldSignal == false and must not direct-write.
        var firstFlush = connection.Enqueue(new TestFrame(firstPayload));
        var secondFlush = connection.Enqueue(new TestFrame(secondPayload));
        firstFlush.ShouldSignal.Should().BeTrue();
        secondFlush.ShouldSignal.Should().BeFalse();
        secondFlush.QueuedBytes.Should().BeGreaterThanOrEqualTo(12);

        connection.FlushOutput(secondFlush);
        transport.WriteCallCount.Should().Be(0);

        connection.FlushOutput(firstFlush);
        var expected = TestFrame.Encode(firstPayload).Concat(TestFrame.Encode(secondPayload)).ToArray();
        await Eventually.TrueAsync(
            () => transport.GetWrittenBytes().Length == expected.Length,
            "the write loop drained both coalesced frames");
        transport.GetWrittenBytes().Should().Equal(expected);
    }

    private static FrameConnection Start(
        ScriptedWriteTransport transport,
        int directWriteThreshold,
        int maxDirectWritePasses = FrameConnection.DefaultMaxDirectWritePasses)
    {
        var connection = new FrameConnection(
            transport,
            new FrameConnectionOptions(),
            TimeProvider.System,
            directWriteThreshold,
            maxDirectWritePasses);
        connection.Start(new RecordingProtocol(connection));
        return connection;
    }

    private static async Task WaitUntilIdleAsync(
        FrameConnection connection,
        ScriptedWriteTransport transport)
    {
        // Let WriteLoopAsync enter WaitForDataAsync so the writer transitions to idle.
        await Eventually.TrueAsync(
            () => connection.IsOpen && transport.WriteCallCount == 0,
            "connection started");
        await Task.Delay(25);
    }
}
