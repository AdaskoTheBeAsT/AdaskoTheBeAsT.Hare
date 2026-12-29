using System;
using System.Buffers.Binary;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test;

/// <summary>Publishing, confirming, delivering and settling must not allocate per message.</summary>
[Collection(nameof(AllocationGroup))]
public sealed class AllocationTest
{
    /// <summary>
    /// One run handles this many messages, so that the state machine of the run itself does not count per message.
    /// </summary>
    private const int MessagesPerRun = 1000;

    /// <summary>
    /// The smallest object has 24 bytes, so this fails when only one message in 24 allocates. It is not zero, because the
    /// state machine of a run is an allocation of the test itself.
    /// </summary>
    private const double MaxBytesPerMessage = 1;

    private const int Warmup = 30;
    private const int Runs = 50;

    private static readonly byte[] Body = new byte[100];

    private static readonly Amqp091Properties Properties = new()
    {
        Persistent = true,
        ContentType = "text/plain",
    };

    [Fact(
        Timeout = Limits.Test,
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    public async Task PublishOnAChannelAsync()
    {
        var broker = new LoopbackBroker();
        await using var client = CreateClient(broker);
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync();

        (await MeasurePublishAsync(channel)).Should().BeLessThan(MaxBytesPerMessage);
    }

    [Fact(
        Timeout = Limits.Test,
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    public async Task PublishThroughAPublisherAsync()
    {
        var broker = new LoopbackBroker();
        await using var client = CreateClient(broker);
        await using var publisher = client.CreatePublisher();

        (await MeasurePublishAsync(publisher)).Should().BeLessThan(MaxBytesPerMessage);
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
        await using var publisher = client.CreatePublisher();
        var message = new Amqp091OutgoingMessage("exchange", "key", Body, Properties);
        var batch = Enumerable.Repeat(message, MessagesPerRun).ToArray();

        var bytes = await AllocationMeter.MeasureAsync(
            async () => await publisher.PublishAsync(batch),
            Warmup,
            Runs);

        (bytes / MessagesPerRun).Should().BeLessThan(MaxBytesPerMessage);
    }

    [Theory(
        Timeout = Limits.Test,
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DeliverAndSettleAsync(bool isHandlerAsynchronous)
    {
        var broker = new LoopbackBroker();
        await using var client = CreateClient(broker);
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = "q",
                ConsumerTag = "c",
            },
            isHandlerAsynchronous ? HandleAsynchronouslyAsync : HandleAsync);
        var delivery = Wire.Delivery(1, "c", 0, Body, Properties);
        var tagPosition = FrameTypes.HeaderSize + sizeof(uint) + 1 + "c".Length;
        var data = Enumerable.Repeat(delivery, MessagesPerRun).SelectMany(bytes => bytes).ToArray();
        var tag = 0;

        var total = await AllocationMeter.MeasureAsync(
            async () =>
            {
                for (var i = 0; i < MessagesPerRun; i++)
                {
                    tag++;
                    BinaryPrimitives.WriteUInt64BigEndian(
                        data.AsSpan((i * delivery.Length) + tagPosition),
                        (ulong)tag);
                }

                broker.Transport.Inject(data);
                while (broker.Settled < tag)
                {
                    await Task.Yield();
                }
            },
            Warmup,
            Runs);

        (total / MessagesPerRun).Should().BeLessThan(MaxBytesPerMessage);
    }

    private static async Task<double> MeasurePublishAsync(IAmqp091Publisher publisher)
    {
        var bytes = await AllocationMeter.MeasureAsync(
            async () =>
            {
                for (var i = 0; i < MessagesPerRun; i++)
                {
                    await publisher.PublishAsync("exchange", "key", Body, Properties);
                }
            },
            Warmup,
            Runs);
        return bytes / MessagesPerRun;
    }

    private static ValueTask HandleAsync(
        Amqp091Delivery delivery,
        CancellationToken cancellationToken) =>
        delivery.Body.Length == Body.Length && !cancellationToken.IsCancellationRequested
            ? ValueTask.CompletedTask
            : throw new InvalidOperationException("The body is wrong.");

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private static async ValueTask HandleAsynchronouslyAsync(
        Amqp091Delivery delivery,
        CancellationToken cancellationToken)
    {
        await Task.Yield();
        await HandleAsync(delivery, cancellationToken);
    }

    private static Amqp091Client CreateClient(LoopbackBroker broker) =>
        new(
            new Amqp091ClientOptions
            {
                TransportFactory = broker,
                Heartbeat = TimeSpan.Zero,
            });
}
