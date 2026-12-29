using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Publishing;

public sealed class ProducerRecoveryTest
{
    private static readonly StreamProducerOptions Unnamed = new("s");

    private static readonly StreamProducerOptions Named = new("s")
    {
        Name = "n",
    };

    [Theory(Timeout = Limits.Test)]
    [InlineData(null, null)]
    [InlineData("n", false)]
    public async Task ALostConnectionLeavesTheOutcomeUnknownAsync(
        string? name,
        bool? republish)
    {
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(
            new StreamProducerOptions("s")
            {
                Name = name,
                RepublishUnconfirmed = republish,
            });
        var publishes = Enumerable.Range(0, 5).Select(_ => producer.PublishAsync("a"u8.ToArray()).AsTask()).ToArray();
        await Eventually.TrueAsync(() => broker.Received.Count == 5, "the messages arrive");

        broker.IsConfirming = true;
        broker.Connections.ElementAt(1).Drop();

        foreach (var publish in publishes)
        {
            (await FluentActions.Awaiting(() => publish).Should().ThrowAsync<PublishOutcomeUnknownException>())
                .Which.InnerException.Should()
                .BeAssignableTo<ConnectionClosedException>();
        }

        await producer.PublishAsync("b"u8.ToArray());
        broker.Received.Should().HaveCount(6);
        broker.Received.Last().Text.Should().Be("b");
        producer.CloseReason.Should().BeNull();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData("n", null)]
    [InlineData(null, true)]
    public async Task UnconfirmedMessagesAreSentAgainWithTheirIdsAsync(
        string? name,
        bool? republish)
    {
        const int count = 200;
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(
            new StreamProducerOptions("s")
            {
                Name = name,
                RepublishUnconfirmed = republish,
            });
        var publishes = Enumerable.Range(1, count).Select(i => PublishNumberAsync(producer, i)).ToArray();
        await Eventually.TrueAsync(() => broker.Received.Count == count, "the messages arrive");
        broker.Connections.ElementAt(1).Confirm(0, 1, 2, 3);
        await Task.WhenAll(publishes[..3]);

        broker.IsConfirming = true;
        broker.Connections.ElementAt(1).Drop();
        await Task.WhenAll(publishes);
        await PublishNumberAsync(producer, count + 1);

        var again = broker.Received.Skip(count).ToArray();
        var ids = again.Select(message => message.Id).ToArray();
        var texts = again.Select(message => message.Text).ToArray();
        var expectedIds = Enumerable.Range(4, count - 2).Select(i => (ulong)i).ToArray();
        var expectedTexts = expectedIds.Select(id => id.ToString(CultureInfo.InvariantCulture)).ToArray();
        ids.Should().Equal(expectedIds);
        texts.Should().Equal(expectedTexts);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ManyLostConnectionsLoseAndDoubleNothingAsync()
    {
        const int count = 2000;
        var broker = new TestBroker
        {
            Intercept = DropBeforeTheTenthConfirm,
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(
            Named with
            {
                MaxUnconfirmed = 50,
            });

        await Task.WhenAll(Enumerable.Range(1, count).Select(i => PublishNumberAsync(producer, i)));

        // Concurrent calls have no order, so only the ids have one.
        broker.Stored.Select(message => (int)message.Id).Should().Equal(Enumerable.Range(1, count));
        broker.Stored.Select(message => int.Parse(message.Text, CultureInfo.InvariantCulture))
            .Order()
            .Should()
            .Equal(Enumerable.Range(1, count));
        broker.Connections.Count.Should().BeGreaterThan(3);
        return;

        static bool DropBeforeTheTenthConfirm(
            BrokerConnection peer,
            ClientFrame frame)
        {
            // The message is stored, but the connection ends before the confirm.
            if (frame.Key == StreamCommandKey.Publish
                && peer.Get(StreamCommandKey.Publish).Length % 10 == 0)
            {
                peer.Drop();
            }

            return false;
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABatchGoesOnAfterALostConnectionWhenItHasANameAsync()
    {
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(
            Named with
            {
                MaxUnconfirmed = 10,
            });
        var numbers = Enumerable.Range(1, 100).ToArray();
        var batch = producer.PublishBatchAsync(numbers.Select(GetBody).ToArray()).AsTask();
        await Eventually.TrueAsync(() => broker.Received.Count == 10, "the window is full");

        broker.IsConfirming = true;
        broker.Connections.ElementAt(1).Drop();
        await batch;

        broker.Stored.Select(message => (int)message.Id).Should().Equal(numbers);
        broker.Stored.Select(message => int.Parse(message.Text, CultureInfo.InvariantCulture)).Should().Equal(numbers);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABatchWithoutANameStopsInTheMiddleAsync()
    {
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(
            Unnamed with
            {
                MaxUnconfirmed = 10,
            });
        var batch = producer.PublishBatchAsync(new ReadOnlyMemory<byte>[100]).AsTask();
        await Eventually.TrueAsync(() => broker.Received.Count == 10, "the window is full");

        broker.IsConfirming = true;
        broker.Connections.ElementAt(1).Drop();

        await FluentActions.Awaiting(() => batch).Should().ThrowAsync<PublishOutcomeUnknownException>();
        await producer.PublishAsync("a"u8.ToArray());
        broker.Received.Should().HaveCount(11);
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(6)]
    [InlineData(18)]
    public async Task AnErrorAboutThePublisherIsNotAnErrorOfTheMessageAsync(ushort code)
    {
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Named);
        var publish = producer.PublishAsync("a"u8.ToArray()).AsTask();
        await Eventually.TrueAsync(() => broker.Received.Count == 1, "the message arrives");

        broker.IsConfirming = true;
        broker.Connections.ElementAt(1).Reject(0, 1, code);

        await publish;
        (await broker.WaitForAsync(StreamCommandKey.DeclarePublisher, 2)).Should().NotBeNull();
        broker.Received.Should().HaveCount(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AMovedStreamIsDeclaredAgainAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Named);
        await using var other = await client.CreateProducerAsync(new StreamProducerOptions("t"));
        var peer = broker.Connections.ElementAt(1);

        peer.ReportUnavailable("s");
        await broker.WaitForAsync(StreamCommandKey.DeclarePublisher, 3);
        await producer.PublishAsync("a"u8.ToArray());
        await other.PublishAsync("b"u8.ToArray());

        peer.IsEnded.Should().BeFalse();
        broker.Connections.Count.Should().Be(2);
        var declared = broker.Connections.SelectMany(connection => connection.Get(StreamCommandKey.DeclarePublisher))
            .Select(frame => frame.ReadRequest())
            .ToArray();
        var streams = declared.Select(reader => (reader.U8(), reader.Str(), reader.Str()).Item3).ToArray();
        streams.Should().Equal("s", "t", "s");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ADeletedStreamEndsTheProducerAsync()
    {
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient(static options => options with
        {
            ReconnectPolicy = new Core.Resilience.ExponentialBackoffReconnectPolicy(
                TimeSpan.FromMilliseconds(1),
                TimeSpan.FromMilliseconds(5),
                maxAttempts: 10),
        });
        await using var producer = await client.CreateProducerAsync(Named);
        var publish = producer.PublishAsync("a"u8.ToArray()).AsTask();
        await Eventually.TrueAsync(() => broker.Received.Count == 1, "the message arrives");

        broker.Script.MissingStreams["s"] = true;
        broker.Connections.ElementAt(1).ReportUnavailable("s");

        await FluentActions.Awaiting(() => publish).Should().ThrowAsync<PublishOutcomeUnknownException>();
        await producer.Completion;
        producer.CloseReason.Should().BeOfType<BrokerException>().Which.Code.Should().Be(2);
        var error = await FluentActions.Awaiting(async () => await producer.PublishAsync("b"u8.ToArray()))
            .Should()
            .ThrowAsync<ConnectionClosedException>();
        error.Which.InnerException.Should().BeSameAs(producer.CloseReason);
        error.Which.IsClientInitiated.Should().BeFalse();
        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 1, "only the locator is connected");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACreationThatFailsLeavesNothingAsync()
    {
        var broker = new TestBroker();
        broker.Script.MissingStreams["s"] = true;
        broker.Script.Codes[StreamCommandKey.DeclarePublisher] = 16;
        await using var client = broker.CreateClient();

        var missing = await FluentActions.Awaiting(() => client.CreateProducerAsync(Unnamed))
            .Should()
            .ThrowAsync<BrokerException>();
        var refused = await FluentActions.Awaiting(() => client.CreateProducerAsync(new StreamProducerOptions("t")))
            .Should()
            .ThrowAsync<BrokerException>();

        missing.Which.Code.Should().Be(2);
        refused.Which.Code.Should().Be(16);
        broker.Transports.OpenCount.Should().Be(1);
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(StreamCommandKey.Metadata)]
    [InlineData(StreamCommandKey.DeclarePublisher)]
    [InlineData(StreamCommandKey.QueryPublisherSequence)]
    public async Task ClosingWhileAProducerIsOpenedLeavesNothingAsync(ushort silentCommand)
    {
        var broker = new TestBroker
        {
            Intercept = (
                _,
                frame) => frame.Key == silentCommand,
        };
        var client = broker.CreateClient(static options => options with
        {
            CloseTimeout = TimeSpan.FromMilliseconds(200),
        });
        var creating = client.CreateProducerAsync(Named);
        await broker.WaitForAsync(silentCommand);

        await Task.WhenAll(client.DisposeAsync().AsTask(), client.DisposeAsync().AsTask());

        broker.Transports.OpenCount.Should().Be(0);
        await FluentActions.Awaiting(() => creating).Should().ThrowAsync<ConnectionClosedException>();
        await FluentActions.Awaiting(() => client.CreateProducerAsync(Named))
            .Should()
            .ThrowAsync<ObjectDisposedException>();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(StreamCommandKey.DeclarePublisher)]
    [InlineData(StreamCommandKey.PeerProperties)]
    public async Task ClosingWhileAProducerReconnectsLeavesNothingAsync(ushort silentCommand)
    {
        var broker = new TestBroker();
        var client = broker.CreateClient(static options => options with
        {
            CloseTimeout = TimeSpan.FromMilliseconds(200),
        });
        var producer = await client.CreateProducerAsync(Named);
        broker.Intercept = (
            _,
            frame) => frame.Key == silentCommand;
        broker.Connections.ElementAt(1).Drop();
        await broker.WaitForConnectionAsync(2);
        await broker.Connections.ElementAt(2).WaitForAsync(silentCommand);

        await producer.DisposeAsync();
        broker.Transports.OpenCount.Should().Be(1);
        await client.DisposeAsync();

        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACanceledCreationIsClosedAsync()
    {
        using var stop = new CancellationTokenSource();
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.DeclarePublisher,
        };
        await using var client = broker.CreateClient(static options => options with
        {
            CloseTimeout = TimeSpan.FromMilliseconds(200),
        });
        var creating = client.CreateProducerAsync(Named, stop.Token);
        await broker.WaitForAsync(StreamCommandKey.DeclarePublisher);

        await stop.CancelAsync();

        await FluentActions.Awaiting(() => creating).Should().ThrowAsync<OperationCanceledException>();
        broker.Transports.OpenCount.Should().Be(1);
    }

    private static Task PublishNumberAsync(
        StreamProducer producer,
        int number) =>
        producer.PublishAsync(GetBody(number)).AsTask();

    private static ReadOnlyMemory<byte> GetBody(int number) =>
        Encoding.UTF8.GetBytes(number.ToString(CultureInfo.InvariantCulture));
}
