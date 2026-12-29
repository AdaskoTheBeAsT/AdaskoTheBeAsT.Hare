using System;
using System.Collections.Generic;
using System.IO.Compression;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Consuming;

public sealed class ConsumeTest
{
    private static readonly StreamConsumerOptions FromFirst = new("s")
    {
        Offset = StreamOffset.First,
    };

    [Fact(Timeout = Limits.Test)]
    public async Task EverySettingIsSentAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();

        await using var consumer = await client.ConsumeAsync(
            new StreamConsumerOptions("s")
            {
                Offset = StreamOffset.At(5),
                Name = "n",
                InitialCredit = 7,
                Filter = new StreamFilter("x", "y")
                {
                    MatchUnfiltered = true,
                },
            },
            new HandlerLog().HandleAsync);

        var request = broker.Subscriptions.Single();
        request.Id.Should().Be(0);
        request.Stream.Should().Be("s");
        request.Start.Should().Be("4:5");
        request.Credit.Should().Be(7);
        request.Properties.Should().BeEquivalentTo("name=n", "filter.0=x", "filter.1=y", "match-unfiltered=true");
        consumer.Stream.Should().Be("s");
        consumer.CloseReason.Should().BeNull();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task MessagesArriveInOrderWithTheirOffsetAndTimeAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        var times = new List<DateTimeOffset>();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            FromFirst,
            (
                delivery,
                cancellationToken) =>
            {
                times.Add(delivery.Timestamp);
                return log.HandleAsync(delivery, cancellationToken);
            });
        var peer = broker.Connections.ElementAt(1);

        peer.Deliver(0, TestChunk.Of(0, "a", "b"));
        peer.Send(
            StreamCommandKey.Deliver,
            new WireWriter().U8(0)
                .U64(2)
                .Bytes(
                    (TestChunk.Of(2, "c") with
                    {
                        Timestamp = 1,
                    }).ToArray()),
            version: 2);

        (await log.WaitAsync(3)).Should().Equal("0:a", "1:b", "2:c");
        times.Should()
            .Equal(
                DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_000),
                DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_000),
                DateTimeOffset.FromUnixTimeMilliseconds(1));
    }

    [Fact(Timeout = Limits.Test)]
    public async Task MessagesBeforeTheRequestedOffsetAreLeftOutAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            new StreamConsumerOptions("s")
            {
                Offset = StreamOffset.At(12),
            },
            log.HandleAsync);

        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(10, "a", "b", "c", "d"));

        (await log.WaitAsync(2)).Should().Equal("12:c", "13:d");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACompressedBatchIsUnpackedAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        var records = TestChunk.Join(["b", "c"]);
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(FromFirst, log.HandleAsync);

        broker.Connections.ElementAt(1)
            .Deliver(
                0,
                TestChunk.OfEntries(
                    0,
                    4,
                    TestChunk.Entry(TestChunk.Message("a")),
                    TestChunk.Batch(compression: 1, count: 2, (uint)records.Length, Compress(records)),
                    TestChunk.Entry(TestChunk.Message("d"))));

        (await log.WaitAsync(4)).Should().Equal("0:a", "1:b", "2:c", "3:d");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task CreditIsReturnedWhenAChunkIsHandledAsync()
    {
        var broker = new TestBroker();
        var gate = new HandlerGate();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(FromFirst, gate.HandleAsync);
        var peer = broker.Connections.ElementAt(1);

        peer.Deliver(0, TestChunk.Of(0, "a", "b"));
        await gate.Entered;
        await Task.Delay(30);
        peer.Get(StreamCommandKey.Credit).Should().BeEmpty();
        gate.Open();

        (await peer.WaitForAsync(StreamCommandKey.Credit)).Body.Should().Equal(0, 0, 1);
        peer.Deliver(0, TestChunk.Of(2, "c"));
        await peer.WaitForAsync(StreamCommandKey.Credit, 2);
        gate.Offsets.Should().Equal(0, 1, 2);
        peer.Get(StreamCommandKey.Credit).Should().HaveCount(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task MoreChunksThanAskedForEndTheConnectionAsync()
    {
        using var loggers = new RecordingLoggerFactory();
        var broker = new TestBroker();
        var gate = new HandlerGate();
        await using var client = broker.CreateClient(loggers: loggers);
        await using var consumer = await client.ConsumeAsync(
            FromFirst with
            {
                InitialCredit = 2,
            },
            gate.HandleAsync);
        var peer = broker.Connections.ElementAt(1);

        for (var i = 0; i < 3; i++)
        {
            peer.Deliver(0, TestChunk.Of((ulong)i, "a"));
        }

        await broker.WaitForSubscriptionsAsync(2);
        loggers.Texts(301).Should().ContainSingle().Which.Should().Contain("more chunks than the consumer asked for");
        gate.Open();
        broker.Connections.Last().Deliver(0, TestChunk.Of(0, "a", "b"));
        await broker.Connections.Last().WaitForAsync(StreamCommandKey.Credit);
        gate.Offsets.Should().Equal(0, 1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ADamagedChunkIsAskedForAgainOnANewConnectionAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(FromFirst, log.HandleAsync);
        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(0, "a"));
        await log.WaitAsync(1);

        broker.Connections.ElementAt(1)
            .Deliver(
                0,
                TestChunk.Of(1, "b") with
                {
                    Checksum = 1,
                });
        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(2, "c"));

        (await broker.WaitForSubscriptionsAsync(2))[^1].Start.Should().Be("4:1");
        broker.Connections.Last().Deliver(0, TestChunk.Of(1, "b", "c"));
        (await log.WaitAsync(3)).Should().Equal("0:a", "1:b", "2:c");

        broker.Connections.Last()
            .Deliver(
                0,
                TestChunk.Of(3, "d") with
                {
                    Checksum = 1,
                });
        (await broker.WaitForSubscriptionsAsync(3))[^1].Start.Should().Be("4:3");
        consumer.CloseReason.Should().BeNull();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AChunkThatIsDamagedInTheStreamEndsTheConsumerAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(FromFirst, log.HandleAsync);

        broker.Connections.ElementAt(1)
            .Deliver(
                0,
                TestChunk.Of(0, "a") with
                {
                    Checksum = 1,
                });
        await broker.WaitForSubscriptionsAsync(2);
        broker.Connections.Last()
            .Deliver(
                0,
                TestChunk.Of(0, "a") with
                {
                    Checksum = 1,
                });
        await consumer.Completion;

        consumer.CloseReason.Should().BeOfType<HareProtocolException>();
        log.Items.Should().BeEmpty();
        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 1, "only the first connection is left");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ChecksumsCanBeIgnoredAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient(options => options with
        {
            VerifyChecksums = false,
        });
        await using var consumer = await client.ConsumeAsync(FromFirst, log.HandleAsync);

        broker.Connections.ElementAt(1)
            .Deliver(
                0,
                TestChunk.Of(0, "a") with
                {
                    Checksum = 1,
                });

        (await log.WaitAsync(1)).Should().Equal("0:a");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACompressionWithoutACodecEndsTheConsumerAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(FromFirst, new HandlerLog().HandleAsync);

        broker.Connections.ElementAt(1)
            .Deliver(
                0,
                TestChunk.OfEntries(
                    0,
                    1,
                    TestChunk.Batch(compression: 2, count: 1, uncompressedLength: 10, [1, 2, 3])));
        await consumer.Completion;

        consumer.CloseReason!.InnerException.Should().BeOfType<NotSupportedException>();
        consumer.CloseReason.Message.Should().Contain("Snappy");
        broker.Connections.Should().HaveCount(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AFilterNeedsABrokerThatKnowsItAsync()
    {
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                PublishVersion = 1,
            },
        };
        await using var client = broker.CreateClient();

        await FluentActions.Awaiting(() => client.ConsumeAsync(
                FromFirst with
                {
                    Filter = new StreamFilter("x"),
                },
                new HandlerLog().HandleAsync))
            .Should()
            .ThrowAsync<BrokerException>()
            .WithMessage("*3.13*");

        broker.Subscriptions.Should().BeEmpty();
        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 1, "only the first connection is left");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ThePredicateDecidesForEachMessageAsync()
    {
        using var metrics = new MetricRecorder();
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient(meters: metrics);
        await using var consumer = await client.ConsumeAsync(
            FromFirst with
            {
                Filter = new StreamFilter("x")
                {
                    Predicate = static delivery => delivery.Offset % 2 == 1,
                },
            },
            log.HandleAsync);

        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(0, "a", "b", "c", "d", "e"));
        await broker.Connections.ElementAt(1).WaitForAsync(StreamCommandKey.Credit);

        log.Items.Should().Equal("1:b", "3:d");
        metrics[HareDiagnosticNames.MessagesConsumed].Should().Be(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AMissingStreamIsReportedAsync()
    {
        var broker = new TestBroker();
        broker.Script.MissingStreams["s"] = true;
        await using var client = broker.CreateClient();

        (await FluentActions.Awaiting(() => client.ConsumeAsync(FromFirst, new HandlerLog().HandleAsync))
                .Should()
                .ThrowAsync<BrokerException>()).Which.Code.Should()
            .Be((int)StreamResponseCode.StreamDoesNotExist);

        broker.Transports.OpenCount.Should().Be(1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheNextNodeIsTriedWhenAReaderFailsAsync()
    {
        using var loggers = new RecordingLoggerFactory();
        var attempts = 0;
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                Nodes = ["node0", "node1", "node2"],
            },
            Intercept = RefuseTheFirst,
        };
        await using var client = broker.CreateClient(loggers: loggers);
        await using var consumer = await client.ConsumeAsync(FromFirst, new HandlerLog().HandleAsync);

        broker.Connections.Should().HaveCount(3);
        loggers.Texts(306).Should().ContainSingle();
        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 2, "the refused connection is closed");
        return;

        bool RefuseTheFirst(
            BrokerConnection peer,
            ClientFrame frame)
        {
            if (frame.Key != StreamCommandKey.Subscribe
                || Interlocked.Increment(ref attempts) != 1)
            {
                return false;
            }

            peer.Reply(frame, (ushort)StreamResponseCode.StreamNotAvailable);
            return true;
        }
    }

    private static byte[] Compress(byte[] content)
    {
        using var writer = new PooledBufferWriter();
        new GZipCompressionCodec(CompressionLevel.Fastest).Compress(content, writer);
        return writer.WrittenSpan.ToArray();
    }
}
