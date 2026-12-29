using System;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AwesomeAssertions;
using Xunit;
using Official = RabbitMQ.Client;

namespace AdaskoTheBeAsT.Hare.Amqp091.IntegrationTest;

public sealed class InteroperabilityTest
{
    private const int TestTimeout = 60_000;

    private static readonly DateTimeOffset Moment = DateTimeOffset.FromUnixTimeSeconds(1_700_000_000);

    private readonly BrokerFixture _fixture;

    public InteroperabilityTest(BrokerFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact(Timeout = TestTimeout)]
    public async Task OfficialClientReadsMessagesFromHareAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var queue = await DeclareAsync(client);
        await using var publisher = client.CreatePublisher();
        var body = RandomNumberGenerator.GetBytes(300_000);

        await publisher.PublishAsync(
            string.Empty,
            queue,
            body,
            new Amqp091Properties
            {
                ContentType = "application/octet-stream",
                Persistent = true,
                Priority = 3,
                CorrelationId = "correlation",
                MessageId = "id-1",
                Timestamp = Moment,
                Headers = CreateHareHeaders(),
            },
            cancellationToken: testToken);

        await using var official = await ConnectOfficialAsync();
        await using var channel = await official.CreateChannelAsync(cancellationToken: testToken);
        var first = await channel.BasicGetAsync(queue, autoAck: true, testToken);
        first!.Body.Span.SequenceEqual(body).Should().BeTrue();
        await publisher.PublishAsync(
            string.Empty,
            queue,
            TestClients.Encode("only a body"),
            cancellationToken: testToken);
        var second = await channel.BasicGetAsync(queue, autoAck: true, testToken);
        first.BasicProperties.ContentType.Should().Be("application/octet-stream");
        first.BasicProperties.Persistent.Should().BeTrue();
        first.BasicProperties.Priority.Should().Be(3);
        first.BasicProperties.CorrelationId.Should().Be("correlation");
        first.BasicProperties.MessageId.Should().Be("id-1");
        first.BasicProperties.Timestamp.UnixTime.Should().Be(Moment.ToUnixTimeSeconds());
        AssertOfficialHeaders(first.BasicProperties.Headers!);
        Encoding.UTF8.GetString(second!.Body.Span).Should().Be("only a body");
        second.BasicProperties.Headers.Should().BeNull();
        await channel.QueueDeleteAsync(queue, ifUnused: false, ifEmpty: false, cancellationToken: testToken);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task HareReadsMessagesFromTheOfficialClientAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var queue = await DeclareAsync(client);
        await using var official = await ConnectOfficialAsync();
        await using var channel = await official.CreateChannelAsync(cancellationToken: testToken);
        var received = new TaskCompletionSource<(string Text, Amqp091Properties Properties)>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
            },
            (
                delivery,
                _) =>
            {
                received.TrySetResult((TestClients.Decode(delivery.Body), delivery.Properties));
                return ValueTask.CompletedTask;
            },
            testToken);

        await channel.BasicPublishAsync(
            string.Empty,
            queue,
            mandatory: true,
            new Official.BasicProperties
            {
                MessageId = "id-2",
                DeliveryMode = Official.DeliveryModes.Persistent,
                Timestamp = new Official.AmqpTimestamp(Moment.ToUnixTimeSeconds()),
                Headers = CreateOfficialHeaders(),
            },
            TestClients.Encode("from the official client"),
            testToken);

        var (text, properties) = await received.Task.WaitAsync(TimeSpan.FromSeconds(10), testToken);
        text.Should().Be("from the official client");
        properties.MessageId.Should().Be("id-2");
        properties.Persistent.Should().BeTrue();
        properties.Timestamp.Should().Be(Moment);
        AssertHareHeaders(properties.Headers!);
        await channel.QueueDeleteAsync(queue, ifUnused: false, ifEmpty: false, cancellationToken: testToken);
    }

    private static async Task<string> DeclareAsync(Amqp091Client client)
    {
        var queue = TestClients.CreateName("interop");
        await client.ConfigureTopologyAsync(
            async (
                topology,
                token) => await topology.QueueDeclareAsync(
                queue,
                arguments: new AmqpMap
                {
                    ["x-queue-type"] = "quorum",
                },
                cancellationToken: token),
            TestContext.Current.CancellationToken);
        return queue;
    }

    private static AmqpMap CreateHareHeaders() =>
        new()
        {
            ["boolean"] = true,
            ["uint8"] = (byte)200,
            ["int8"] = (sbyte)-5,
            ["uint16"] = (ushort)60_000,
            ["int16"] = (short)-300,
            ["uint32"] = 4_000_000_000U,
            ["int32"] = -70_000,
            ["int64"] = -5_000_000_000L,
            ["single"] = 1.5F,
            ["double"] = 2.25D,
            ["decimal"] = 12.34M,
            ["timestamp"] = Moment,
            ["string"] = "text",
            ["binary"] = new byte[]
            {
                1,
                2,
                3,
            },
            ["list"] = AmqpValue.FromList(1, "two"),
            ["map"] = new AmqpMap
            {
                ["inner"] = 7,
            },
            ["null"] = AmqpValue.Null,
        };

    private static Dictionary<string, object?> CreateOfficialHeaders() =>
        new(StringComparer.Ordinal)
        {
            ["boolean"] = true,
            ["uint8"] = (byte)200,
            ["int8"] = (sbyte)-5,
            ["uint16"] = (ushort)60_000,
            ["int16"] = (short)-300,
            ["uint32"] = 4_000_000_000U,
            ["int32"] = -70_000,
            ["int64"] = -5_000_000_000L,
            ["single"] = 1.5F,
            ["double"] = 2.25D,
            ["decimal"] = 12.34M,
            ["timestamp"] = new Official.AmqpTimestamp(Moment.ToUnixTimeSeconds()),
            ["string"] = "text",
            ["binary"] = new Official.BinaryTableValue([1, 2, 3]),
            ["list"] = new List<object?>
            {
                1,
                "two",
            },
            ["map"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["inner"] = 7,
            },
            ["null"] = null,
        };

    private static void AssertHareHeaders(AmqpMap headers)
    {
        headers.Count.Should().Be(17);
        headers["boolean"].AsBoolean().Should().BeTrue();
        headers["uint8"].AsInt64().Should().Be(200);
        headers["int8"].AsInt64().Should().Be(-5);
        headers["uint16"].AsInt64().Should().Be(60_000);
        headers["int16"].AsInt64().Should().Be(-300);
        headers["uint32"].AsInt64().Should().Be(4_000_000_000L);
        headers["int32"].AsInt64().Should().Be(-70_000);
        headers["int64"].AsInt64().Should().Be(-5_000_000_000L);
        headers["single"].AsSingle().Should().Be(1.5F);
        headers["double"].AsDouble().Should().Be(2.25D);
        headers["decimal"].AsDecimal().Should().Be(12.34M);
        headers["timestamp"].AsTimestamp().Should().Be(Moment);
        headers["string"].AsString().Should().Be("text");
        headers["binary"].AsBinary().ToArray().Should().Equal(1, 2, 3);
        headers["list"].AsList().Should().Equal(1, "two");
        headers["map"].AsMap()["inner"].AsInt64().Should().Be(7);
        headers["null"].IsNull.Should().BeTrue();
    }

    private static void AssertOfficialHeaders(IDictionary<string, object?> headers)
    {
        headers.Should().HaveCount(17);
        headers["boolean"].Should().Be(expected: true);
        headers["uint8"].Should().Be((byte)200);
        headers["int8"].Should().Be((sbyte)-5);
        headers["uint16"].Should().Be((ushort)60_000);
        headers["int16"].Should().Be((short)-300);
        headers["uint32"].Should().Be(4_000_000_000U);
        headers["int32"].Should().Be(-70_000);
        headers["int64"].Should().Be(-5_000_000_000L);
        headers["single"].Should().Be(1.5F);
        headers["double"].Should().Be(2.25D);
        headers["decimal"].Should().Be(12.34M);
        headers["timestamp"].Should().Be(new Official.AmqpTimestamp(Moment.ToUnixTimeSeconds()));
        headers["string"].Should().BeEquivalentTo("text"u8.ToArray());
        headers["binary"]
            .Should()
            .BeOfType<Official.BinaryTableValue>()
            .Which.Bytes.Should()
            .Equal(1, 2, 3);
        var list = headers["list"].Should().BeAssignableTo<IList<object?>>().Which;
        list.Should()
            .BeEquivalentTo(
                new object[]
                {
                    1,
                    "two"u8.ToArray(),
                });
        headers["map"].Should().BeAssignableTo<IDictionary<string, object?>>().Which["inner"].Should().Be(7);
        headers["null"].Should().BeNull();
    }

    private Task<Official.IConnection> ConnectOfficialAsync()
    {
        var endpoint = _fixture.Broker.AmqpEndpoint;
        var factory = new Official.ConnectionFactory
        {
            HostName = endpoint.Host,
            Port = endpoint.Port,
            UserName = BrokerContainer.UserName,
            Password = BrokerContainer.Password,
        };
        return factory.CreateConnectionAsync(TestContext.Current.CancellationToken);
    }
}
