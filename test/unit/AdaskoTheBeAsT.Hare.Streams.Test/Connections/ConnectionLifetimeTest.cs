using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Connections;

public sealed class ConnectionLifetimeTest
{
    [Fact(Timeout = Limits.Test)]
    public async Task CloseIsTheLastFrameAndEveryCallWaitsForItAsync()
    {
        var broker = new TestBroker();
        var connection = await TestConnections.OpenAsync(broker);
        var peer = broker.Connections.Single();

        await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => Task.Run(async () => await connection.DisposeAsync())));
        await connection.DisposeAsync();

        broker.Transports.OpenCount.Should().Be(0);
        await broker.Transports.BrokerCompletion;
        var last = peer.Frames.Last();
        last.Key.Should().Be(StreamCommandKey.Close);
        last.Body[4..].Should().Equal(new WireWriter().U16(1).Str("Closed by the client").ToArray());
        peer.Get(StreamCommandKey.Close).Should().ContainSingle();
        var later = () => connection.DeleteAsync("s", CancellationToken.None);
        (await later.Should().ThrowAsync<ConnectionClosedException>()).Which.IsClientInitiated.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ClosingWhileRequestsAreSentWritesNothingAfterTheCloseAsync()
    {
        for (var i = 0; i < 50; i++)
        {
            var broker = new TestBroker();
            var connection = await TestConnections.OpenAsync(broker);
            var senders = Enumerable.Range(0, 4)
                .Select(_ => Task.Run(() => SendUntilClosedAsync(connection)))
                .ToArray();
            await broker.WaitForAsync(StreamCommandKey.Delete);

            await connection.DisposeAsync();

            await Task.WhenAll(senders);
            await broker.Transports.BrokerCompletion;
            broker.Connections.Single().Frames.Last().Key.Should().Be(StreamCommandKey.Close);
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABrokerThatDoesNotAnswerTheCloseIsLeftAfterTheTimeoutAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.Close,
        };
        var connection = await TestConnections.OpenAsync(broker, time: time);

        var closing = connection.DisposeAsync().AsTask();
        await broker.WaitForAsync(StreamCommandKey.Close);
        closing.IsCompleted.Should().BeFalse();
        await AdvanceUntilAsync(time, closing);

        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABrokerThatStoppedReadingDoesNotBlockTheCloseAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker();
        var connection = await TestConnections.OpenAsync(broker, time: time);
        broker.Connections.Single().Transport.BlockWritesUntil(new TaskCompletionSource().Task);

        await AdvanceUntilAsync(time, connection.DisposeAsync().AsTask());

        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task PendingRequestsEndWithTheConnectionAsync()
    {
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.Create,
        };
        var connection = await TestConnections.OpenAsync(broker);
        var pending = connection.CreateAsync("s", [], CancellationToken.None);

        await connection.DisposeAsync();

        (await FluentActions.Awaiting(() => pending).Should().ThrowAsync<ConnectionClosedException>())
            .Which.IsClientInitiated.Should()
            .BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task HeartbeatsAreSentAndASilentBrokerIsNoticedAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                HeartbeatSeconds = 10,
            },
        };
        await using var connection = await TestConnections.OpenAsync(broker, time: time);
        var peer = broker.Connections.Single();

        time.Advance(TimeSpan.FromSeconds(5));
        (await peer.WaitForAsync(StreamCommandKey.Heartbeat)).Body.Should().BeEmpty();
        connection.IsOpen.Should().BeTrue();
        await AdvanceUntilAsync(time, connection.Completion);

        connection.Frames.CloseReason.Should().BeOfType<HeartbeatTimeoutException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task HeartbeatsOfTheBrokerKeepTheConnectionOpenAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                HeartbeatSeconds = 10,
            },
        };
        await using var connection = await TestConnections.OpenAsync(broker, time: time);
        var peer = broker.Connections.Single();

        for (var i = 1; i <= 20; i++)
        {
            peer.Send(Hex.Parse("00000004 0017 0001"));
            await connection.DeleteAsync("s", CancellationToken.None);
            time.Advance(TimeSpan.FromSeconds(5));
        }

        await connection.DeleteAsync("s", CancellationToken.None);
        connection.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task WithoutHeartbeatsSilenceIsAllowedAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                HeartbeatSeconds = 0,
            },
        };
        await using var connection = await TestConnections.OpenAsync(
            broker,
            static options => options with
            {
                Heartbeat = TimeSpan.Zero,
            },
            time);

        time.Advance(TimeSpan.FromDays(1));
        await connection.DeleteAsync("s", CancellationToken.None);

        broker.Connections.Single().Get(StreamCommandKey.Heartbeat).Should().BeEmpty();
    }

    private static async Task SendUntilClosedAsync(IStreamRequestChannel connection)
    {
        while (await Record.ExceptionAsync(async () => await connection.DeleteAsync("s", CancellationToken.None)) is
               null)
        {
            await Task.Yield();
        }
    }

    private static Task AdvanceUntilAsync(
        FakeTimeProvider time,
        Task task) =>
        Eventually.TrueAsync(
            () =>
            {
                time.Advance(TimeSpan.FromSeconds(1));
                return task.IsCompleted;
            },
            "the task ends");
}
