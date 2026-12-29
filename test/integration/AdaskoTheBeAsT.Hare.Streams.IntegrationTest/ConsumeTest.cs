using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.IntegrationTest;

public sealed class ConsumeTest : IAsyncDisposable
{
    private readonly StreamClient _client;
    private readonly string _stream = TestClients.NewName();
    private readonly MessageCollector _collector = new();

    public ConsumeTest(BrokerFixture fixture)
    {
        _client = TestClients.Create(fixture.Broker.StreamEndpoint);
    }

    public ValueTask DisposeAsync() => _client.DisposeAsync();

    [Fact(Timeout = 60_000)]
    public async Task PropertiesSurviveTheTripAsync()
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        await producer.PublishAsync(
            new StreamOutgoingMessage(
                new AmqpMessage(TestMessages.Body("order"))
                {
                    Properties = new AmqpProperties
                    {
                        MessageId = "id-1",
                        Subject = "created",
                    },
                    ApplicationProperties = [with([new KeyValuePair<string, AmqpValue>("region", "eu")])],
                }));
        var received = new TaskCompletionSource<(string Id, string? Subject, string Region)>();

        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.First,
            },
            (
                delivery,
                _) =>
            {
                var properties = delivery.Message.GetProperties()!;
                delivery.Message.TryGetApplicationProperty("region"u8, out var region);
                received.SetResult((properties.MessageId.AsString(), properties.Subject, region.AsString()));
                return ValueTask.CompletedTask;
            });

        (await received.Task.WaitAsync(TimeSpan.FromSeconds(10))).Should().Be(("id-1", "created", "eu"));
    }

    [Theory(Timeout = 60_000)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task ASmallCreditDoesNotStallAsync(int credit)
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        foreach (var body in TestMessages.Bodies(50))
        {
            await producer.PublishAsync(body);
        }

        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.First,
                InitialCredit = credit,
            },
            _collector.HandleAsync);

        await _collector.WaitForAsync(50, TimeSpan.FromSeconds(10));
        _collector.Texts.Should().Equal(TestMessages.Texts(50));
    }

    [Fact(Timeout = 60_000)]
    public async Task StartsAtAnOffsetInTheMiddleOfAChunkAsync()
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        await producer.PublishBatchAsync(TestMessages.Bodies(100));

        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.At(42),
            },
            _collector.HandleAsync);

        await _collector.WaitForAsync(58);
        _collector.Messages[0].Offset.Should().Be(42);
        _collector.Texts.Should().Equal(TestMessages.Texts(100)[42..]);
    }

    [Fact(Timeout = 60_000)]
    public async Task StartsAtTheEndAsync()
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        await producer.PublishBatchAsync(TestMessages.Bodies(100, "old"));

        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream),
            _collector.HandleAsync);
        await producer.PublishAsync(TestMessages.Body("new"));

        await _collector.WaitForAsync(1);
        _collector.Texts.Should().Equal("new");
    }

    [Fact(Timeout = 60_000)]
    public async Task StartsAtTheLastChunkAsync()
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        await producer.PublishAsync(TestMessages.Body("old"));
        await producer.PublishAsync(TestMessages.Body("last"));

        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.Last,
            },
            _collector.HandleAsync);

        await _collector.WaitForAsync(1);
        _collector.Texts.Should().Equal("last");
    }

    [Fact(Timeout = 60_000)]
    public async Task StartsAtATimeAsync()
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        await producer.PublishAsync(TestMessages.Body("old"));
        await Task.Delay(1500);
        var time = DateTimeOffset.UtcNow.AddSeconds(-0.5);
        await producer.PublishAsync(TestMessages.Body("new"));

        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.At(time),
            },
            _collector.HandleAsync);

        await _collector.WaitForAsync(1);
        _collector.Texts.Should().Equal("new");
        _collector.Messages[0].Timestamp.Should().BeCloseTo(DateTimeOffset.UtcNow, TimeSpan.FromSeconds(30));
    }

    [Fact(Timeout = 60_000)]
    public async Task FiltersByValueAsync()
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        foreach (var place in new[]
                 {
                     "eu",
                     "us",
                     "eu",
                     "asia",
                 })
        {
            var messages = TestMessages.Bodies(100, place)
                .Select(body => new StreamOutgoingMessage(
                    new AmqpMessage(body)
                    {
                        ApplicationProperties = [with([new KeyValuePair<string, AmqpValue>("region", place)])],
                    })
                {
                    FilterValue = place,
                })
                .ToArray();
            await producer.PublishBatchAsync(messages);
        }

        await producer.PublishAsync(TestMessages.Body("unfiltered"));
        var filter = new StreamFilter("eu")
        {
            Predicate = delivery => delivery.Message.TryGetApplicationProperty("region"u8, out var place)
                                    && string.Equals(place.AsString(), "eu", StringComparison.Ordinal),
        };

        await using (var consumer = await _client.ConsumeAsync(
                         new StreamConsumerOptions(_stream)
                         {
                             Offset = StreamOffset.First,
                             Filter = filter,
                         },
                         _collector.HandleAsync))
        {
            await _collector.WaitForAsync(200);
        }

        string[] expected = [.. TestMessages.Texts(100, "eu"), .. TestMessages.Texts(100, "eu")];
        _collector.Texts.Should().Equal(expected);

        var withUnfiltered = new MessageCollector();
        await using var second = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.First,
                Filter = new StreamFilter("asia")
                {
                    MatchUnfiltered = true,
                },
            },
            withUnfiltered.HandleAsync);
        await Eventually.TrueAsync(() => withUnfiltered.Texts.Contains("unfiltered"), "the last message arrived");
        withUnfiltered.Texts.Should().Contain(TestMessages.Texts(100, "asia")).And.NotContain("us1");
    }

    [Fact(Timeout = 60_000)]
    public async Task AHandlerErrorStopsTheConsumerByDefaultAsync()
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        await producer.PublishBatchAsync(TestMessages.Bodies(10));
        var handled = 0;

        var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.First,
            },
            (
                _,
                _) => ++handled == 3 ? throw new InvalidOperationException("broken") : ValueTask.CompletedTask);

        await consumer.Completion.WaitAsync(TimeSpan.FromSeconds(10));
        handled.Should().Be(3);
        consumer.CloseReason!.InnerException.Should().BeOfType<InvalidOperationException>();
    }

    [Fact(Timeout = 60_000)]
    public async Task ClosingWaitsForTheHandlerAndStoresItsOffsetAsync()
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        await producer.PublishBatchAsync(TestMessages.Bodies(10));
        var entered = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.First,
                Name = "reader",
                Tracking = StreamOffsetTracking.Automatic,
            },
            async (
                delivery,
                _) =>
            {
                if (delivery.Offset == 5)
                {
                    entered.SetResult();
                    await release.Task;
                }
            });
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var close = consumer.DisposeAsync().AsTask();
        await Task.Delay(300);
        close.IsCompleted.Should().BeFalse();
        release.SetResult();
        await close.WaitAsync(TimeSpan.FromSeconds(10));

        (await _client.Offsets.QueryOffsetAsync("reader", _stream)).Should().Be(5);
    }

    [Theory(Timeout = 60_000)]
    [InlineData(StreamOffsetTracking.Automatic)]
    [InlineData(StreamOffsetTracking.Manual)]
    public async Task ANewConsumerContinuesAfterTheStoredOffsetAsync(StreamOffsetTracking tracking)
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        await producer.PublishBatchAsync(TestMessages.Bodies(1000));
        var options = new StreamConsumerOptions(_stream)
        {
            Offset = StreamOffset.First,
            Name = "reader",
            Tracking = tracking,
            AutoStoreMessageCount = 100,
        };
        await using (var first = await _client.ConsumeAsync(options, HandleAsync))
        {
            await _collector.WaitForAsync(1000);
        }

        await producer.PublishBatchAsync(TestMessages.Bodies(10, "new"));
        await using var second = await _client.ConsumeAsync(options, HandleAsync);
        await _collector.WaitForAsync(1010);
        string[] expected = [.. TestMessages.Texts(1000), .. TestMessages.Texts(10, "new")];
        _collector.Texts.Should().Equal(expected);

        ValueTask HandleAsync(
            StreamDelivery delivery,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            _collector.Add(delivery);
            if (tracking == StreamOffsetTracking.Manual)
            {
                delivery.StoreOffset();
            }

            return ValueTask.CompletedTask;
        }
    }

    [Fact(Timeout = 60_000)]
    public async Task AutomaticTrackingStoresInIntervalsAsync()
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.First,
                Name = "reader",
                Tracking = StreamOffsetTracking.Automatic,
                AutoStoreInterval = TimeSpan.FromMilliseconds(200),
            },
            _collector.HandleAsync);
        await producer.PublishAsync(TestMessages.Body("one"));
        await _collector.WaitForAsync(1);

        ulong? stored = null;
        while (stored is null)
        {
            await Task.Delay(50);
            stored = await _client.Offsets.QueryOffsetAsync("reader", _stream);
        }

        stored.Should().Be(_collector.Messages[0].Offset);
    }

    [Fact(Timeout = 60_000)]
    public async Task DeletingTheStreamEndsTheConsumerAsync()
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        var consumer = await _client.ConsumeAsync(new StreamConsumerOptions(_stream), _collector.HandleAsync);

        await _client.Topology.DeleteStreamAsync(_stream);

        await consumer.Completion.WaitAsync(TimeSpan.FromSeconds(30));
        consumer.CloseReason.Should()
            .BeOfType<BrokerException>()
            .Which.Code.Should()
            .Be((int)StreamResponseCode.StreamDoesNotExist);
    }

    [Fact(Timeout = 60_000)]
    public async Task ASingleActiveConsumerTakesOverAfterTheStoredOffsetAsync()
    {
        await using var producer = await CreateStreamAsync(TestContext.Current.CancellationToken);
        await producer.PublishBatchAsync(TestMessages.Bodies(100));
        var options = new StreamConsumerOptions(_stream)
        {
            Offset = StreamOffset.First,
            Name = "group",
            Tracking = StreamOffsetTracking.Automatic,
            SingleActiveConsumer = true,
        };
        var second = new MessageCollector();
        var active = await _client.ConsumeAsync(options, _collector.HandleAsync);
        await _collector.WaitForAsync(100);
        await using var waiting = await _client.ConsumeAsync(options, second.HandleAsync);
        await producer.PublishAsync(TestMessages.Body("still first"));
        await _collector.WaitForAsync(101);
        second.Count.Should().Be(0);

        await active.DisposeAsync();
        await producer.PublishAsync(TestMessages.Body("now second"));

        await second.WaitForAsync(1);
        second.Texts.Should().Equal("now second");
    }

    private async Task<StreamProducer> CreateStreamAsync(CancellationToken cancellationToken)
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), cancellationToken);
        return await _client.CreateProducerAsync(new StreamProducerOptions(_stream), cancellationToken);
    }
}
