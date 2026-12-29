using System;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Connections;

public sealed class ConnectionLifetimeTest
{
    [Fact(Timeout = Limits.Test)]
    public async Task DisposeClosesEverythingInOrderAndOnlyOnceAsync()
    {
        var broker = new TestBroker();
        var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync();
        await channel.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = "q",
            },
            static (
                _,
                _) => ValueTask.CompletedTask);

        await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => Task.Run(async () => await client.DisposeAsync())));
        await client.DisposeAsync();
        await connection.DisposeAsync();
        await channel.DisposeAsync();
        await broker.Transports.BrokerCompletion;

        uint[] expected = [MethodIds.BasicCancel, MethodIds.ChannelClose, MethodIds.ConnectionClose];
        broker.Connection.Frames.TakeLast(3).Select(frame => frame.Method).Should().Equal(expected);
        broker.Transports.OpenCount.Should().Be(0);
        connection.IsOpen.Should().BeFalse();
        connection.CloseReason.Should().BeOfType<ConnectionClosedException>().Which.IsClientInitiated.Should().BeTrue();
        connection.Completion.IsCompletedSuccessfully.Should().BeTrue();
        await client.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<ObjectDisposedException>();
        client.Invoking(c => c.CreatePublisher()).Should().Throw<ObjectDisposedException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task DisposeOfAnUnusedClientDoesNothingAsync()
    {
        var broker = new TestBroker();

        await broker.CreateClient().DisposeAsync();

        broker.Connections.Should().BeEmpty();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task DisposeWhileConnectingClosesTheTransportAsync()
    {
        var broker = new TestBroker
        {
            OnGreeting = static _ => { },
        };
        var client = broker.CreateClient();
        var connecting = client.ConnectAsync();
        await broker.WaitForConnectionAsync(1);

        await client.DisposeAsync();

        broker.Transports.OpenCount.Should().Be(0);
        await connecting.Invoking(t => t).Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task DisposeWaitsForASlowBrokerButNotForeverAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker();
        broker.Ignore(MethodIds.ConnectionClose);
        var client = broker.CreateClient(
            o => o with
            {
                CloseTimeout = TimeSpan.FromSeconds(3),
            },
            timeProvider: time);
        await client.ConnectAsync();

        var disposal = client.DisposeAsync().AsTask();
        await broker.Connection.WaitForAsync(MethodIds.ConnectionClose);
        disposal.IsCompleted.Should().BeFalse();
        broker.Transports.OpenCount.Should().Be(1);
        await Eventually.TrueAsync(
            () =>
            {
                time.Advance(TimeSpan.FromSeconds(1));
                return disposal.IsCompleted;
            },
            "the client gave up");

        await disposal;
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnswersACloseOfTheBrokerWithNothingBehindItAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient(o => o with
        {
            ReconnectPolicy = new NoRetryPolicy(),
        });
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync();
        broker.On(
            MethodIds.QueuePurge,
            (
                c,
                _) => c.Send(Wire.Close(0, 320, "CONNECTION_FORCED - restart")));
        var pending = channel.QueuePurgeAsync("q");

        var error = await pending.Invoking(t => t).Should().ThrowAsync<ConnectionClosedException>();
        await connection.Completion;
        await broker.Transports.BrokerCompletion;

        error.Which.InnerException.Should().BeOfType<Amqp091BrokerException>().Which.IsTransient.Should().BeTrue();
        connection.CloseReason.Should().BeSameAs(error.Which.InnerException);
        broker.Connection.Frames.Last().Method.Should().Be(MethodIds.ConnectionCloseOk);
        channel.IsOpen.Should().BeFalse();
        channel.Completion.IsCompletedSuccessfully.Should().BeTrue();
        await channel.Invoking(c => c.QueuePurgeAsync("q")).Should().ThrowAsync<ConnectionClosedException>();
        channel.Invoking(c => c.Ack(1)).Should().Throw<ConnectionClosedException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task DisposeLetsTheAnswerToACloseOfTheBrokerLeaveAsync()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var broker = new TestBroker();
        await using var client = broker.CreateClient(o => o with
        {
            ReconnectPolicy = new NoRetryPolicy(),
        });
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync();
        broker.On(
            MethodIds.QueuePurge,
            (
                c,
                _) =>
            {
                c.Transport.BlockWritesUntil(release.Task);
                c.Send(Wire.Close(0, 320, "CONNECTION_FORCED - restart"));
            });
        await channel.Invoking(c => c.QueuePurgeAsync("q")).Should().ThrowAsync<ConnectionClosedException>();

        var disposal = connection.DisposeAsync().AsTask();
        await disposal.WaitAsync(TimeSpan.FromMilliseconds(200))
            .ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext | ConfigureAwaitOptions.SuppressThrowing);

        disposal.IsCompleted.Should().BeFalse();
        release.SetResult();
        await disposal;
        await broker.Transports.BrokerCompletion;
        broker.Connection.Frames.Last().Method.Should().Be(MethodIds.ConnectionCloseOk);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task GivesTheBrokerErrorToTheCallThatCausedItAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync();
        broker.Ignore(MethodIds.QueuePurge);
        broker.On(
            MethodIds.QueueDelete,
            (
                c,
                _) => c.Send(Wire.Close(0, 540, "NOT_IMPLEMENTED - no", MethodIds.QueueDelete)));
        var purge = channel.QueuePurgeAsync("q");
        var delete = channel.QueueDeleteAsync("q");

        (await delete.Invoking(t => t).Should().ThrowAsync<Amqp091BrokerException>()).Which.Code.Should().Be(540);
        await purge.Invoking(t => t).Should().ThrowAsync<ConnectionClosedException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task SendsHeartbeatsAndNoticesASilentBrokerAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker();
        broker.On(
            MethodIds.ConnectionStartOk,
            (
                c,
                _) => c.Send(TestBroker.Tune(heartbeat: 10)));
        await using var client = broker.CreateClient(
            o => o with
            {
                Heartbeat = TimeSpan.FromSeconds(60),
                ReconnectPolicy = new NoRetryPolicy(),
            },
            timeProvider: time);
        var connection = await client.GetConnectionAsync();

        for (var i = 0; i < 10; i++)
        {
            broker.Connection.Send(Wire.Frame(FrameTypes.Heartbeat, 0, []));
            var expected = i / 2;
            time.Advance(TimeSpan.FromSeconds(3));
            await Eventually.TrueAsync(
                () => broker.Connection.Frames.Where(f => f.Type == FrameTypes.Heartbeat).Take(expected).Count()
                      >= expected,
                "a heartbeat was sent");
        }

        connection.IsOpen.Should().BeTrue();
        await Eventually.TrueAsync(
            () =>
            {
                time.Advance(TimeSpan.FromSeconds(3));
                return !connection.IsOpen;
            },
            "the silence was noticed");
        connection.CloseReason.Should().BeOfType<HeartbeatTimeoutException>();
        await connection.Completion;
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task KeepsTheCloseOfTheClientWhenBothSidesCloseAsync()
    {
        var broker = new TestBroker();
        broker.On(
            MethodIds.ConnectionClose,
            (
                c,
                _) =>
            {
                c.Send(Wire.Close(0, 320, "CONNECTION_FORCED - restart"));
                c.Send(Wire.Method(0, MethodIds.ConnectionCloseOk));
            });
        var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();

        await client.DisposeAsync();
        await broker.Transports.BrokerCompletion;

        connection.Completion.IsCompletedSuccessfully.Should().BeTrue();
        broker.Connection.Frames.Last().Method.Should().Be(MethodIds.ConnectionClose);
    }
}
