using System;
using System.Buffers.Binary;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

/// <summary>Publishing, confirming, delivering and settling must not allocate per message.</summary>
[Collection(nameof(AllocationGroup))]
public sealed class AllocationTest
{
    private const int TestTimeout = 60_000;

    /// <summary>
    /// One run handles this many messages, so that the state machine of the run itself does not count per message.
    /// </summary>
    private const int MessagesPerRun = 1_000;

    /// <summary>
    /// The smallest object has 24 bytes, so this fails when only one message in 24 allocates. It is not zero, because the
    /// state machine of a run is an allocation of the test itself.
    /// </summary>
    private const double MaxBytesPerMessage = 1;

    private const int Warmup = 30;

    // Enough that a large array, which its pool gives up at a garbage collection between rounds, does not matter.
    private const int Runs = 200;

    // Large enough to be written with four bytes.
    private const uint FirstDeliveryId = 0x01000000;

    private static readonly AmqpPublisherOptions ToQueue = new()
    {
        Address = AmqpAddress.Queue("q"),
    };

    private static readonly byte[] Body = new byte[100];

    [Theory(
        Timeout = TestTimeout,
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PublishAsync(bool hasProperties)
    {
        await using var client = CreateClient(new LoopbackBroker());
        await using var publisher = await client.CreatePublisherAsync(ToQueue, TestContext.Current.CancellationToken);
        var message = new AmqpMessage(Body)
        {
            Header = new AmqpHeader
            {
                Durable = true,
            },
            Properties = new AmqpProperties
            {
                ContentType = "text/plain",
            },
        };

        var total = await AllocationMeter.MeasureAsync(
            async () =>
            {
                for (var i = 0; i < MessagesPerRun; i++)
                {
                    await (hasProperties ? publisher.PublishAsync(message) : publisher.PublishAsync(Body));
                }
            },
            Warmup,
            Runs);

        (total / MessagesPerRun).Should().BeLessThan(MaxBytesPerMessage);
    }

    [Theory(
        Timeout = TestTimeout,
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PublishInBatchesAsync(bool republishes)
    {
        await using var client = CreateClient(new LoopbackBroker());
        await using var publisher = await client.CreatePublisherAsync(
            ToQueue with
            {
                RepublishUnconfirmed = republishes,
            },
            TestContext.Current.CancellationToken);
        var batch = Enumerable.Repeat(new ReadOnlyMemory<byte>(Body), MessagesPerRun).ToArray();

        var total = await AllocationMeter.MeasureAsync(
            async () => await publisher.PublishBatchAsync(batch),
            Warmup,
            Runs);

        (total / MessagesPerRun).Should().BeLessThan(MaxBytesPerMessage);
    }

    [Theory(
        Timeout = TestTimeout,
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
            new AmqpConsumerOptions("q")
            {
                Credit = 4 * MessagesPerRun,
            },
            isHandlerAsynchronous ? HandleAsynchronouslyAsync : HandleAsync,
            TestContext.Current.CancellationToken);
        var delivery = EncodeDelivery();
        var idPosition = delivery.AsSpan().IndexOf("\u0070\u0001\0\0\0"u8) + 1;
        var data = Enumerable.Repeat(delivery, MessagesPerRun).SelectMany(bytes => bytes).ToArray();
        var count = 0u;

        var total = await AllocationMeter.MeasureAsync(
            async () =>
            {
                for (var i = 0; i < MessagesPerRun; i++)
                {
                    BinaryPrimitives.WriteUInt32BigEndian(
                        data.AsSpan((i * delivery.Length) + idPosition),
                        FirstDeliveryId + count);
                    count++;
                }

                broker.Transport.Inject(data);
                while (broker.Settled < count)
                {
                    await Task.Yield();
                }
            },
            Warmup,
            Runs);

        (total / MessagesPerRun).Should().BeLessThan(MaxBytesPerMessage);
    }

    private static byte[] EncodeDelivery()
    {
        using var writer = new PooledBufferWriter();
        AmqpMessage.WriteData(writer, Body);
        return BrokerFrame.Encode(
            channel: 0,
            PerformativeCode.Transfer,
            [
                0u, FirstDeliveryId, new byte[]
                {
                    1,
                },
                0u, false, false,
            ],
            writer.WrittenSpan.ToArray());
    }

    private static ValueTask HandleAsync(
        AmqpDelivery delivery,
        CancellationToken cancellationToken) =>
        delivery.Body.Length == Body.Length && !cancellationToken.IsCancellationRequested
            ? ValueTask.CompletedTask
            : throw new InvalidOperationException("The body is wrong.");

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private static async ValueTask HandleAsynchronouslyAsync(
        AmqpDelivery delivery,
        CancellationToken cancellationToken)
    {
        await Task.Yield();
        await HandleAsync(delivery, cancellationToken);
    }

    private static AmqpClient CreateClient(LoopbackBroker broker) =>
        new(
            new AmqpClientOptions
            {
                TransportFactory = broker,
                Heartbeat = TimeSpan.Zero,
            });
}
