using System;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Publishing;

public sealed class PublishTest
{
    private static readonly StreamProducerOptions Unnamed = new("s");

    private static readonly StreamProducerOptions Named = new("s")
    {
        Name = "n",
    };

    [Fact(Timeout = Limits.Test)]
    public async Task AMessageHasTheBytesOfTheProtocolAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Unnamed);

        await producer.PublishAsync("hi"u8.ToArray());
        await producer.PublishAsync(
            new StreamOutgoingMessage("hi"u8.ToArray())
            {
                FilterValue = "f",
            });
        await producer.PublishAsync(new StreamOutgoingMessage(new AmqpMessage("hi"u8.ToArray())));

        var frames = broker.Connections.ElementAt(1).Get(StreamCommandKey.Publish);
        frames[0].Version.Should().Be(1);
        frames[0].Body.Should().Equal(Hex.Parse("00 00000001 0000000000000001 00000007 005375a0026869"));
        frames[1].Version.Should().Be(2);
        frames[1].Body.Should().Equal(Hex.Parse("00 00000001 0000000000000002 0001 66 00000007 005375a0026869"));
        frames[2].Version.Should().Be(1);
        frames[2].Body.Should().Equal(Hex.Parse("00 00000001 0000000000000003 00000007 005375a0026869"));
        producer.Stream.Should().Be("s");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABatchForABusySocketIsPackedIntoFewFramesThatRespectTheLimitAsync()
    {
        const int count = 5000;
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                FrameMax = 4096,
            },
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(
            Unnamed with
            {
                MaxUnconfirmed = count,
            });
        var bodies = Enumerable.Range(0, count).Select(i => (ReadOnlyMemory<byte>)new byte[i % 50]).ToArray();
        var busy = new TaskCompletionSource();
        broker.Connections.ElementAt(1).Transport.BlockWritesUntil(busy.Task);

        var publish = producer.PublishBatchAsync(bodies).AsTask();
        await Task.Delay(50);
        busy.SetResult();
        await publish;

        var frames = broker.Connections.ElementAt(1).Get(StreamCommandKey.Publish);
        frames.Length.Should().BeLessThan(count / 10);
        frames.Max(frame => frame.Body.Length + 4).Should().BeLessThanOrEqualTo(4096);
        var received = broker.Received.Select(message => (message.Id, message.Text.Length)).ToArray();
        var expected = bodies.Select((
                body,
                i) => ((ulong)(i + 1), body.Length))
            .ToArray();
        received.Should().Equal(expected);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnEntryWithoutRoomInTheLastFrameIsEncodedOnlyOnceAsync()
    {
        const int count = 10;
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                FrameMax = 4096,
            },
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Unnamed);
        var busy = new TaskCompletionSource();
        broker.Connections.ElementAt(1).Transport.BlockWritesUntil(busy.Task);
        var entries = Enumerable.Range(0, count).Select(_ => new CountingMemory(1500)).ToArray();

        var publishes = entries
            .Select(entry => producer.PublishCompressedBatchAsync(
                    new[]
                    {
                        entry.Content,
                    },
                    StreamCompression.None)
                .AsTask())
            .ToArray();
        busy.SetResult();
        await Task.WhenAll(publishes);

        entries.Should().OnlyContain(entry => entry.Reads == 1);
        broker.Received.Should().HaveCount(count);
        broker.Connections.ElementAt(1).Get(StreamCommandKey.Publish).Length.Should().BeLessThan(count);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABatchMixesMessagesWithAndWithoutFilterAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Unnamed);
        var messages = Enumerable.Range(0, 100)
            .Select(i => new StreamOutgoingMessage(
                new[]
                {
                    (byte)('a' + (i % 26)),
                })
            {
                FilterValue = i % 3 == 0 ? null : "f",
            })
            .ToArray();

        await producer.PublishBatchAsync(messages);
        await producer.PublishBatchAsync(ReadOnlyMemory<StreamOutgoingMessage>.Empty);

        var received = string.Concat(broker.Received.Select(message => message.Text));
        received.Should().Be(string.Concat(Enumerable.Range(0, 100).Select(i => (char)('a' + (i % 26)))));
        broker.Received.Where(message => string.Equals(message.Filter, "f", StringComparison.Ordinal))
            .Should()
            .HaveCount(66);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACompressedBatchIsOneEntryWithOneIdAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Named);
        StreamOutgoingMessage[] messages = [new("hi"u8.ToArray()), new("ho"u8.ToArray())];

        await producer.PublishCompressedBatchAsync(messages, StreamCompression.None);
        await producer.PublishCompressedBatchAsync(messages, StreamCompression.GZip);

        broker.Connections.ElementAt(1).Get(StreamCommandKey.Publish)[0]
            .Body.Should()
            .Equal(
                Hex.Parse(
                    "00 00000001 0000000000000001 80 0002 00000016 00000016 00000007 005375a0026869 00000007 005375a002686f"));
        var compressed = broker.Received.Last();
        compressed.Id.Should().Be(2);
        compressed.BatchCount.Should().Be(2);
        compressed.Compression.Should().Be(1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACompressedBatchCanHavePlainBodiesAsync()
    {
        var codec = new RecordingCodec();
        var broker = new TestBroker();
        await using var client = broker.CreateClient(options => options with
        {
            CompressionCodecs = [codec],
        });
        await using var producer = await client.CreateProducerAsync(Unnamed);
        ReadOnlyMemory<byte>[] bodies = ["hi"u8.ToArray(), "ho"u8.ToArray()];

        await producer.PublishCompressedBatchAsync(bodies, StreamCompression.None);
        await producer.PublishCompressedBatchAsync(bodies, StreamCompression.Lz4);

        var frames = broker.Connections.ElementAt(1).Get(StreamCommandKey.Publish);
        frames[0]
            .Body.Should()
            .Equal(
                Hex.Parse(
                    "00 00000001 0000000000000001 80 0002 00000016 00000016 00000007 005375a0026869 00000007 005375a002686f"));
        frames[1]
            .Body.Should()
            .Equal(
                Hex.Parse(
                    "00 00000001 0000000000000002 b0 0002 00000016 00000016 00000007 005375a0026869 00000007 005375a002686f"));
        codec.Compressed.Should().Be(1);
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(StreamCompression.None)]
    [InlineData(StreamCompression.Lz4)]
    public async Task ABatchIsSentAgainAfterALossAsync(StreamCompression compression)
    {
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient(options => options with
        {
            CompressionCodecs = [new RecordingCodec()],
        });
        await using var producer = await client.CreateProducerAsync(Named);
        ReadOnlyMemory<byte>[] bodies = ["hi"u8.ToArray(), "ho"u8.ToArray()];
        var publish = producer.PublishCompressedBatchAsync(bodies, compression).AsTask();
        await Eventually.TrueAsync(() => broker.Received.Count == 1, "the batch arrives");

        broker.IsConfirming = true;
        broker.Connections.ElementAt(1).Drop();
        await publish;

        var received = broker.Received.ToArray();
        received.Should().HaveCount(2);
        received[1].Id.Should().Be(received[0].Id);
        received[1].Content.Should().Equal(received[0].Content);
        received[1].BatchCount.Should().Be(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABatchIsNotCompressedBeforeThereIsRoomToSendItAsync()
    {
        var codec = new RecordingCodec();
        var broker = new TestBroker();
        await using var client = broker.CreateClient(options =>
            options with
            {
                CompressionCodecs = [codec],
                OutputHighWaterMark = 4096,
            });
        await using var producer = await client.CreateProducerAsync(Unnamed);
        var busy = new TaskCompletionSource();
        broker.Connections.ElementAt(1).Transport.BlockWritesUntil(busy.Task);
        ReadOnlyMemory<byte>[] bodies = [new byte[5000]];
        var sending = producer.PublishAsync(bodies[0]).AsTask();
        await Task.Delay(50);
        var waiting = producer.PublishAsync(bodies[0]).AsTask();

        var batch = producer.PublishCompressedBatchAsync(bodies, StreamCompression.Lz4).AsTask();
        await Task.Delay(50);

        codec.Compressed.Should().Be(0);
        busy.SetResult();
        await Task.WhenAll(sending, waiting, batch);
        codec.Compressed.Should().Be(1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACompressedBatchHasNoIdsAndNoFiltersAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Named);
        StreamOutgoingMessage[][] wrong =
        [
            [],
            [
                new(ReadOnlyMemory<byte>.Empty)
                {
                    PublishingId = 1,
                },
            ],
            [
                new(ReadOnlyMemory<byte>.Empty)
                {
                    FilterValue = "f",
                },
            ],
        ];

        foreach (var messages in wrong)
        {
            await FluentActions.Awaiting(async () =>
                    await producer.PublishCompressedBatchAsync(messages, StreamCompression.None))
                .Should()
                .ThrowAsync<ArgumentException>();
        }

        StreamOutgoingMessage[] good = [new(ReadOnlyMemory<byte>.Empty)];
        await FluentActions
            .Awaiting(async () => await producer.PublishCompressedBatchAsync(good, StreamCompression.Lz4))
            .Should()
            .ThrowAsync<NotSupportedException>();
        broker.Received.Should().BeEmpty();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ARejectedMessageFailsAloneAsync()
    {
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Unnamed);
        var first = producer.PublishAsync("a"u8.ToArray()).AsTask();
        var second = producer.PublishAsync("b"u8.ToArray()).AsTask();
        await Eventually.TrueAsync(() => broker.Received.Count == 2, "both messages arrive");
        var peer = broker.Connections.ElementAt(1);

        peer.Reject(0, 1, 14);
        peer.Confirm(0, 2);

        var error = (await FluentActions.Awaiting(() => first).Should().ThrowAsync<StreamPublishRejectedException>())
            .Which;
        error.Code.Should().Be(StreamResponseCode.FrameTooLarge);
        error.Should().BeAssignableTo<PublishRejectedException>();
        await second;
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABatchFailsAsSoonAsOneMessageIsRejectedAsync()
    {
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Unnamed);
        var batch = producer.PublishBatchAsync(new ReadOnlyMemory<byte>[3]).AsTask();
        await Eventually.TrueAsync(() => broker.Received.Count == 3, "all messages arrive");
        var peer = broker.Connections.ElementAt(1);

        peer.Confirm(0, 1);
        await Task.Delay(20);
        batch.IsCompleted.Should().BeFalse();
        peer.Reject(0, 2, 15);

        await FluentActions.Awaiting(() => batch).Should().ThrowAsync<StreamPublishRejectedException>();
        peer.Confirm(0, 3);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ConfirmsCanComeInAnyOrderAndForUnknownIdsAsync()
    {
        const int count = 300;
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Unnamed);
        var publishes = Enumerable.Range(0, count).Select(_ => producer.PublishAsync(new byte[1]).AsTask()).ToArray();
        await Eventually.TrueAsync(() => broker.Received.Count == count, "all messages arrive");

        broker.Connections.ElementAt(1)
            .Confirm(0, [9999, .. Enumerable.Range(1, count).Reverse().Select(i => (ulong)i), 1, 1]);

        await Task.WhenAll(publishes);
        producer.CloseReason.Should().BeNull();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheWindowLimitsWhatABrokerWithoutConfirmsGetsAsync()
    {
        using var stop = new CancellationTokenSource();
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
        var publishes = Enumerable.Range(0, 25).Select(_ => producer.PublishAsync(new byte[1]).AsTask()).ToArray();
        var batch = producer.PublishBatchAsync(new ReadOnlyMemory<byte>[5], stop.Token).AsTask();
        await Eventually.TrueAsync(() => broker.Received.Count == 10, "the window is full");
        await Task.Delay(50);
        broker.Received.Should().HaveCount(10);

        await stop.CancelAsync();
        await FluentActions.Awaiting(() => batch).Should().ThrowAsync<OperationCanceledException>();
        var peer = broker.Connections.ElementAt(1);
        for (ulong id = 1; id <= 25; id++)
        {
            var expected = (int)id;
            await Eventually.TrueAsync(() => broker.Received.Count >= expected, "the next message arrives");
            peer.Confirm(0, id);
        }

        await Task.WhenAll(publishes);
        broker.Received.Should().HaveCount(25);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACanceledPublishKeepsItsPlaceUntilTheConfirmAsync()
    {
        using var stop = new CancellationTokenSource();
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(
            Unnamed with
            {
                MaxUnconfirmed = 1,
            });
        var canceled = producer.PublishAsync(new byte[1], stop.Token).AsTask();
        await Eventually.TrueAsync(() => broker.Received.Count == 1, "the message arrives");

        await stop.CancelAsync();

        await FluentActions.Awaiting(() => canceled).Should().ThrowAsync<OperationCanceledException>();
        var next = producer.PublishAsync(new byte[1]).AsTask();
        await Task.Delay(50);
        broker.Received.Should().ContainSingle();
        var peer = broker.Connections.ElementAt(1);
        peer.Confirm(0, 1);
        await Eventually.TrueAsync(() => broker.Received.Count == 2, "the next message arrives");
        peer.Confirm(0, 2);
        await next;
        await FluentActions.Awaiting(async () => await producer.PublishAsync(new byte[1], stop.Token))
            .Should()
            .ThrowAsync<OperationCanceledException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task PublishingIdsMustIncreaseAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Named);
        StreamOutgoingMessage[] ids = [WithId(5), new(new byte[1]), WithId(10)];

        await producer.PublishBatchAsync(ids);
        await FluentActions.Awaiting(async () => await producer.PublishAsync(WithId(10)))
            .Should()
            .ThrowAsync<ArgumentOutOfRangeException>();
        await producer.PublishAsync(new byte[1]);

        broker.Received.Select(message => message.Id).Should().Equal(5, 6, 10, 11);
        await using var unnamed = await client.CreateProducerAsync(Unnamed);
        await FluentActions.Awaiting(async () => await unnamed.PublishAsync(WithId(1)))
            .Should()
            .ThrowAsync<ArgumentException>();
        await FluentActions.Awaiting(() => unnamed.GetLastPublishingIdAsync())
            .Should()
            .ThrowAsync<InvalidOperationException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ANamedProducerGoesOnAfterTheLastStoredIdAsync()
    {
        var broker = new TestBroker();
        broker.Script.Sequences[BrokerScript.KeyOf("n", "s")] = 41;
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(Named);

        (await producer.GetLastPublishingIdAsync()).Should().Be(41);
        await producer.PublishAsync("a"u8.ToArray());

        broker.Stored.Single().Id.Should().Be(42);
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(null)]
    [InlineData("n")]
    public async Task AMessageThatDoesNotFitIntoAFrameIsRefusedAsync(string? name)
    {
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                FrameMax = 5000,
            },
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(
            new StreamProducerOptions("s")
            {
                Name = name,
                MaxUnconfirmed = 1,
            });

        await FluentActions.Awaiting(async () => await producer.PublishAsync(new byte[5000]))
            .Should()
            .ThrowAsync<ArgumentException>()
            .WithMessage("*5000*");
        await producer.PublishAsync("a"u8.ToArray());

        broker.Received.Single().Id.Should().Be(1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AFilterNeedsABrokerThatKnowsItAsync()
    {
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                Version = "3.12.0",
                PublishVersion = 1,
            },
        };
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(
            Unnamed with
            {
                MaxUnconfirmed = 1,
            });
        var message = new StreamOutgoingMessage(Encoding.UTF8.GetBytes("a"))
        {
            FilterValue = "f",
        };

        await FluentActions.Awaiting(async () => await producer.PublishAsync(message))
            .Should()
            .ThrowAsync<BrokerException>()
            .WithMessage("*3.12.0*");
        await producer.PublishAsync("a"u8.ToArray());

        broker.Received.Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ClosingWaitsForTheConfirmsAsync()
    {
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient();
        var producer = await client.CreateProducerAsync(Unnamed);
        var publish = producer.PublishAsync("a"u8.ToArray()).AsTask();
        await Eventually.TrueAsync(() => broker.Received.Count == 1, "the message arrives");

        var closing = Task.WhenAll(producer.DisposeAsync().AsTask(), producer.DisposeAsync().AsTask());
        var refused = await FluentActions.Awaiting(async () => await producer.PublishAsync("b"u8.ToArray()))
            .Should()
            .ThrowAsync<ConnectionClosedException>();
        refused.Which.IsClientInitiated.Should().BeTrue();
        await Task.Delay(50);
        closing.IsCompleted.Should().BeFalse();
        broker.Connections.ElementAt(1).Confirm(0, 1);

        await publish;
        await closing;
        producer.Completion.IsCompleted.Should().BeTrue();
        broker.Transports.OpenCount.Should().Be(1);
        broker.Received.Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ClosingWithoutConfirmsReportsAnUnknownOutcomeAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            IsConfirming = false,
        };
        await using var client = broker.CreateClient(time: time);
        var producer = await client.CreateProducerAsync(Named);
        var publish = producer.PublishAsync("a"u8.ToArray()).AsTask();
        await Eventually.TrueAsync(() => broker.Received.Count == 1, "the message arrives");

        var closing = producer.DisposeAsync().AsTask();
        await Eventually.TrueAsync(
            () =>
            {
                time.Advance(TimeSpan.FromSeconds(1));
                return closing.IsCompleted;
            },
            "the producer is closed");

        await FluentActions.Awaiting(() => publish).Should().ThrowAsync<PublishOutcomeUnknownException>();
        broker.Transports.OpenCount.Should().Be(1);
    }

    private static StreamOutgoingMessage WithId(ulong id) =>
        new(new byte[1])
        {
            PublishingId = id,
        };
}
