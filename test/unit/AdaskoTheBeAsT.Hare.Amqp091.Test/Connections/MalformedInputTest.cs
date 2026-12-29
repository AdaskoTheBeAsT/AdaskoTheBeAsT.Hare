using System;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Connections;

public sealed class MalformedInputTest
{
    private const string DeliveryToConsumer = "01 0001 00000014 003C003C 0163 0000000000000001 00 0165 016B CE";

    [Theory(Timeout = Limits.Test)]
    [InlineData("01 0001 00000004 003C0050 00")]
    [InlineData("01 0001 7FFFFFFF")]
    [InlineData("01 0001 FFFFFFFF")]
    [InlineData("01 0001 00000000 CE")]
    [InlineData("01 0001 00000004 003C0050 CE")]
    [InlineData("01 0001 0000000D 003C0050 0000000000000001 00 CE")]
    [InlineData("01 0001 0000000D 003C0078 0000000000000001 00 CE")]
    [InlineData("01 0001 0000000D 003C0050 0000000000000000 00 CE")]
    [InlineData("01 0001 00000004 0032000B CE")]
    [InlineData("01 0001 00000004 00320015 CE")]
    [InlineData("01 0001 00000004 03E703E7 CE")]
    [InlineData("01 0009 00000004 00140029 CE")]
    [InlineData("04 0001 00000004 00140029 CE")]
    [InlineData("08 0001 00000000 CE")]
    [InlineData("02 0000 00000000 CE")]
    [InlineData("01 0000 00000004 000A0047 CE")]
    [InlineData("02 0001 0000000E 003C 0000 0000000000000000 0000 CE")]
    [InlineData("03 0001 00000001 61 CE")]
    [InlineData(DeliveryToConsumer + "03 0001 00000001 61 CE")]
    [InlineData(DeliveryToConsumer + "01 0001 00000004 0032001F CE")]
    [InlineData(DeliveryToConsumer + "02 0001 0000000E 0032 0000 0000000000000000 0000 CE")]
    [InlineData(DeliveryToConsumer + "02 0001 00000004 003C 0000 CE")]
    [InlineData(DeliveryToConsumer + "02 0001 0000000E 003C 0000 FFFFFFFFFFFFFFFF 0000 CE")]
    [InlineData(DeliveryToConsumer + "02 0001 0000000E 003C 0000 0000000000100001 0000 CE")]
    [InlineData(
        DeliveryToConsumer
        + "02 0001 0000000E 003C 0000 0000000000000001 0000 CE 03 0001 00000002 6161 CE")]
    [InlineData(
        DeliveryToConsumer
        + "02 0001 0000000E 003C 0000 0000000000000000 0000 CE"
        + DeliveryToConsumer
        + "02 0001 0000000E 003C 0000 0000000000000000 0000 CE")]
    [InlineData("01 0001 00000014 003C0047 0000000000000001 00 0165 016B 00000000 CE")]
    public async Task ClosesTheConnectionWithAProtocolErrorAsync(string hex)
    {
        var data = Convert.FromHexString(hex.Replace(" ", string.Empty, StringComparison.Ordinal));
        var broker = new TestBroker();
        broker.Ignore(MethodIds.QueuePurge);
        await using var client = broker.CreateClient(o => o with
        {
            MaxMessageSize = 1024 * 1024,
            ReconnectPolicy = new NoRetryPolicy(),
        });
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync();
        var consumer = await channel.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = "q",
                ConsumerTag = "c",
                AcknowledgeMode = Amqp091AcknowledgeMode.Manual,
            },
            static (
                _,
                _) => ValueTask.CompletedTask);
        var pending = channel.QueuePurgeAsync("q");

        broker.Connection.Send(data);

        var error = await pending.Invoking(t => t).Should().ThrowAsync<ConnectionClosedException>();
        error.Which.InnerException.Should().BeOfType<HareProtocolException>();
        await connection.Completion;
        connection.CloseReason.Should().BeOfType<HareProtocolException>();
        await consumer.Completion;
        consumer.CloseReason.Should().BeOfType<HareProtocolException>();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReportsMalformedPropertiesWhenTheyAreReadAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient(o => o with
        {
            ReconnectPolicy = new NoRetryPolicy(),
        });
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync();
        await channel.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = "q",
                ConsumerTag = "c",
            },
            static (
                delivery,
                _) => new ValueTask(Task.FromResult(delivery.Properties)));

        broker.Connection.Send(
            Convert.FromHexString(
                (DeliveryToConsumer + "02 0001 0000000F 003C 0000 0000000000000000 8000 09 CE")
                .Replace(" ", string.Empty, StringComparison.Ordinal)));

        await connection.Completion;
        connection.CloseReason.Should().BeOfType<HareProtocolException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task DamagedTrafficNeverHangsAsync()
    {
        var random = new Random(2025);
        for (var i = 0; i < 200; i++)
        {
            var broker = new TestBroker();
            await using var client = broker.CreateClient(o => o with
            {
                ReconnectPolicy = new NoRetryPolicy(),
            });
            var connection = await client.GetConnectionAsync();
            var channel = await connection.OpenChannelAsync();
            var consumer = await channel.ConsumeAsync(
                new Amqp091ConsumerOptions
                {
                    Queue = "q",
                    ConsumerTag = "c",
                },
                static (
                    delivery,
                    _) => new ValueTask(Task.FromResult(delivery.Properties)));
            var body = Encoding.UTF8.GetBytes(new string('x', random.Next(300)));
            var data = Enumerable.Range(1, 5)
                .SelectMany(tag => Wire.Delivery(1, "c", (ulong)tag, body, partSize: 100))
                .ToArray();
            for (var n = 0; n < 6; n++)
            {
                data[random.Next(data.Length)] = (byte)random.Next(256);
            }

            broker.Connection.Send(data);
            broker.Connection.Drop();

            await connection.Completion;
            await consumer.Completion;
            await consumer.DisposeAsync();
            connection.CloseReason.Should().BeAssignableTo<HareException>();
        }
    }
}
