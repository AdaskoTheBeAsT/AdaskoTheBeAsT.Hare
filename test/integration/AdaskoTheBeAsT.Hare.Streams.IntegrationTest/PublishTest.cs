using System;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.IntegrationTest;

public sealed class PublishTest : IAsyncDisposable
{
    private readonly StreamClient _client;
    private readonly string _stream = TestClients.NewName();

    public PublishTest(BrokerFixture fixture)
    {
        _client = TestClients.Create(fixture.Broker.StreamEndpoint);
    }

    public ValueTask DisposeAsync() => _client.DisposeAsync();

    [Fact(Timeout = 60_000)]
    public async Task ConcurrentPublishesAreAllStoredAsync()
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        await using var producer = await _client.CreateProducerAsync(new StreamProducerOptions(_stream));

        await Task.WhenAll(TestMessages.Bodies(5000).Select(body => producer.PublishAsync(body).AsTask()));

        (await ReadAllAsync(5000)).Order(StringComparer.Ordinal)
            .Should()
            .Equal(TestMessages.Texts(5000).Order(StringComparer.Ordinal));
    }

    [Fact(Timeout = 60_000)]
    public async Task ABatchLargerThanTheWindowKeepsItsOrderAsync()
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        await using var producer = await _client.CreateProducerAsync(
            new StreamProducerOptions(_stream)
            {
                MaxUnconfirmed = 100,
            });

        await producer.PublishBatchAsync(TestMessages.Bodies(50_000));

        (await ReadAllAsync(50_000)).Should().Equal(TestMessages.Texts(50_000));
    }

    [Theory(Timeout = 60_000)]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(1_000_000)]
    public async Task BodiesOfAnySizeArriveAsync(int size)
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        await using var producer = await _client.CreateProducerAsync(new StreamProducerOptions(_stream));
        var text = new string('x', size);

        await producer.PublishAsync(TestMessages.Body(text));

        (await ReadAllAsync(1)).Should().Equal(text);
    }

    [Fact(Timeout = 60_000)]
    public async Task ATooLargeMessageFailsAloneAsync()
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        await using var producer = await _client.CreateProducerAsync(new StreamProducerOptions(_stream));

        var publish = async () => await producer.PublishAsync(new byte[2_000_000]);

        await publish.Should().ThrowAsync<ArgumentException>();
        await producer.PublishAsync(TestMessages.Body("next"));
        (await ReadAllAsync(1)).Should().Equal("next");
    }

    [Theory(Timeout = 60_000)]
    [InlineData(StreamCompression.None)]
    [InlineData(StreamCompression.GZip)]
#if NET11_0_OR_GREATER
    [InlineData(StreamCompression.Zstandard)]
#endif
    public async Task CompressedBatchesArriveBetweenOtherMessagesAsync(StreamCompression compression)
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        await using var producer = await _client.CreateProducerAsync(new StreamProducerOptions(_stream));
        var messages = TestMessages.Bodies(1000, "batch").Select(body => new StreamOutgoingMessage(body)).ToArray();

        await producer.PublishAsync(TestMessages.Body("before"));
        await producer.PublishCompressedBatchAsync(messages, compression);
        await producer.PublishAsync(TestMessages.Body("after"));

        string[] expected = ["before", .. TestMessages.Texts(1000, "batch"), "after"];
        (await ReadAllAsync(1002)).Should().Equal(expected);
    }

    [Theory(Timeout = 60_000)]
    [InlineData(StreamCompression.None)]
    [InlineData(StreamCompression.GZip)]
    public async Task ConcurrentCompressedBatchesArriveOnceAndWholeAsync(StreamCompression compression)
    {
        const int size = 100;
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        await using var producer = await _client.CreateProducerAsync(
            new StreamProducerOptions(_stream)
            {
                MaxUnconfirmed = 3,
            });
        var names = TestMessages.Texts(100, "batch").Select(name => $"{name}-").Order(StringComparer.Ordinal).ToArray();

        await Task.WhenAll(
            names.Select(name =>
                producer.PublishCompressedBatchAsync(TestMessages.Bodies(size, name), compression).AsTask()));

        // Calls that wait at the same time have no order, so the batches are sorted, but not the messages inside them.
        (await ReadAllAsync(names.Length * size))
            .Chunk(size)
            .OrderBy(batch => batch[0], StringComparer.Ordinal)
            .SelectMany(batch => batch)
            .Should()
            .Equal(names.SelectMany(name => TestMessages.Texts(size, name)));
    }

    [Fact(Timeout = 60_000)]
    public async Task ANamedProducerDropsDuplicatesAsync()
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        var options = new StreamProducerOptions(_stream)
        {
            Name = "importer",
        };
        await using (var first = await _client.CreateProducerAsync(options))
        {
            (await first.GetLastPublishingIdAsync()).Should().Be(0);
            await first.PublishAsync(
                new StreamOutgoingMessage(TestMessages.Body("ten"))
                {
                    PublishingId = 10,
                });
            await first.PublishAsync(TestMessages.Body("eleven"));
        }

        await using var second = await _client.CreateProducerAsync(options);
        (await second.GetLastPublishingIdAsync()).Should().Be(11);
        var repeat = async () => await second.PublishAsync(
            new StreamOutgoingMessage(TestMessages.Body("again"))
            {
                PublishingId = 11,
            });
        await repeat.Should().ThrowAsync<ArgumentOutOfRangeException>();
        await second.PublishAsync(TestMessages.Body("twelve"));

        (await ReadAllAsync(3)).Should().Equal("ten", "eleven", "twelve");
        (await second.GetLastPublishingIdAsync()).Should().Be(12);
    }

    [Fact(Timeout = 60_000)]
    public async Task AProducerForAnUnknownStreamFailsAtOnceAsync()
    {
        var create = () => _client.CreateProducerAsync(
            new StreamProducerOptions(_stream),
            TestContext.Current.CancellationToken);

        (await create.Should().ThrowAsync<BrokerException>())
            .Which.Code.Should()
            .Be((int)StreamResponseCode.StreamDoesNotExist);
    }

    [Fact(Timeout = 60_000)]
    public async Task DeletingTheStreamEndsTheProducerAsync()
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        var producer = await _client.CreateProducerAsync(new StreamProducerOptions(_stream));
        await producer.PublishAsync(TestMessages.Body("one"));

        await _client.Topology.DeleteStreamAsync(_stream);

        await producer.Completion.WaitAsync(TimeSpan.FromSeconds(30));
        producer.CloseReason.Should()
            .BeOfType<BrokerException>()
            .Which.Code.Should()
            .Be((int)StreamResponseCode.StreamDoesNotExist);
        var publish = async () => await producer.PublishAsync(TestMessages.Body("two"));
        await publish.Should().ThrowAsync<ConnectionClosedException>();
    }

    private async Task<string[]> ReadAllAsync(int count)
    {
        var collector = new MessageCollector();
        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.First,
            },
            collector.HandleAsync);
        await collector.WaitForAsync(count);
        return collector.Texts;
    }
}
