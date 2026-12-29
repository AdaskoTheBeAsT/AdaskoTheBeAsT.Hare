using System;
using System.Buffers.Binary;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test;

/// <summary>Publishing, confirming and delivering must not allocate per message.</summary>
[Collection(nameof(AllocationGroup))]
public sealed class AllocationTest
{
    private const int MessagesPerRun = 1000;

    /// <summary>
    /// The smallest object has 24 bytes, so this fails when only one message in 24 allocates. It is not zero, because the
    /// state machine of a run is an allocation of the test itself.
    /// </summary>
    private const double MaxBytesPerMessage = 1;

    /// <summary>
    /// A caller that waits for room needs a state machine. The runtime pools only a few of them for each core, so the
    /// others allocate, but not all.
    /// </summary>
    private const double MaxBytesPerWaitingMessage = 100;

    private const int Warmup = 30;
    private const int Runs = 50;

    private static readonly ReadOnlyMemory<byte> Body = new byte[100];

    [Theory(
        Timeout = Limits.Test,
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    [InlineData(null)]
    [InlineData("name")]
    public async Task PublishOneByOneAsync(string? name)
    {
        var broker = new LoopbackBroker();
        await using var client = CreateClient(broker);
        await using var producer = await client.CreateProducerAsync(
            new StreamProducerOptions("s")
            {
                Name = name,
            });

        var bytes = await AllocationMeter.MeasureAsync(
            async () =>
            {
                for (var i = 0; i < MessagesPerRun; i++)
                {
                    await producer.PublishAsync(Body);
                }
            },
            Warmup,
            Runs);

        (bytes / MessagesPerRun).Should().BeLessThan(MaxBytesPerMessage);
    }

    [Theory(
        Timeout = Limits.Test,
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    [InlineData(MessagesPerRun, MaxBytesPerMessage)]
    [InlineData(10, MaxBytesPerWaitingMessage)]
    public async Task PublishInOneLoopAsync(
        int maxUnconfirmed,
        double maxBytesPerMessage)
    {
        var broker = new LoopbackBroker();
        await using var client = CreateClient(broker);
        await using var producer = await client.CreateProducerAsync(
            new StreamProducerOptions("s")
            {
                MaxUnconfirmed = maxUnconfirmed,
            });
        var unconfirmed = new ValueTask[MessagesPerRun / 10];

        var bytes = await AllocationMeter.MeasureAsync(
            async () =>
            {
                for (var i = 0; i < MessagesPerRun; i++)
                {
                    var place = i % unconfirmed.Length;
                    await unconfirmed[place];
                    unconfirmed[place] = producer.PublishAsync(Body);
                }

                for (var i = 0; i < unconfirmed.Length; i++)
                {
                    await unconfirmed[i];
                    unconfirmed[i] = default;
                }
            },
            Warmup,
            Runs);

        (bytes / MessagesPerRun).Should().BeLessThan(maxBytesPerMessage);
    }

    [Fact(
        Timeout = Limits.Test,
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    public async Task PublishInBatchesAsync()
    {
        var broker = new LoopbackBroker();
        await using var client = CreateClient(broker);
        await using var producer = await client.CreateProducerAsync(new StreamProducerOptions("s"));
        var batch = Enumerable.Repeat(Body, MessagesPerRun).ToArray();

        var bytes = await AllocationMeter.MeasureAsync(
            async () => await producer.PublishBatchAsync(batch),
            Warmup,
            Runs);

        (bytes / MessagesPerRun).Should().BeLessThan(MaxBytesPerMessage);
    }

    [Fact(
        Timeout = Limits.Test,
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    public async Task PublishAsOneEntryAsync()
    {
        var broker = new LoopbackBroker();
        await using var client = CreateClient(broker);
        await using var producer = await client.CreateProducerAsync(new StreamProducerOptions("s"));
        var batch = Enumerable.Repeat(Body, 10).ToArray();

        var bytes = await AllocationMeter.MeasureAsync(
            async () =>
            {
                for (var i = 0; i < MessagesPerRun; i++)
                {
                    await producer.PublishCompressedBatchAsync(batch, StreamCompression.None);
                }
            },
            Warmup,
            Runs);

        // The limit is per entry here, which is stricter.
        (bytes / MessagesPerRun).Should().BeLessThan(MaxBytesPerMessage);
    }

    [Theory(
        Timeout = Limits.Test,
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DeliverAsync(bool isHandlerAsynchronous)
    {
        var broker = new LoopbackBroker();
        var handled = new HandlerCounter();
        await using var client = CreateClient(broker);
        await using var consumer = await client.ConsumeAsync(
            new StreamConsumerOptions("s")
            {
                Offset = StreamOffset.First,
            },
            isHandlerAsynchronous ? handled.HandleAsynchronouslyAsync : handled.HandleAsync);
        var chunk = TestChunk.Of(0, [.. Enumerable.Repeat(new string('a', 100), MessagesPerRun)]).ToArray();
        var frame = WireWriter.Frame(StreamCommandKey.Deliver, new WireWriter().U8(0).Bytes(chunk));
        var offsetPosition = frame.Length - chunk.Length + TestChunk.OffsetPosition;
        var expected = 0;

        var bytes = await AllocationMeter.MeasureAsync(
            async () =>
            {
                BinaryPrimitives.WriteUInt64BigEndian(frame.AsSpan(offsetPosition), (ulong)expected);
                expected += MessagesPerRun;
                broker.Transport.Inject(frame);
                while (handled.Count < expected)
                {
                    await Task.Yield();
                }
            },
            Warmup,
            Runs);

        (bytes / MessagesPerRun).Should().BeLessThan(MaxBytesPerMessage);
    }

    private static StreamClient CreateClient(LoopbackBroker broker) =>
        new(
            new StreamClientOptions
            {
                TransportFactory = broker,
                Heartbeat = TimeSpan.Zero,
            });
}
