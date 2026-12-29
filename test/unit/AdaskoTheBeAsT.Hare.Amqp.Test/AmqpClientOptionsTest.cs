using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

public sealed class AmqpClientOptionsTest
{
    public static TheoryData<string> Invalid { get; } =
    [
        "no endpoint",
        "no mechanism",
        "no virtual host",
        "no name",
        "short heartbeat",
        "long heartbeat",
        "connect timeout",
        "request timeout",
        "close timeout",
        "small frame",
        "high water mark",
        "send buffer",
        "receive buffer",
    ];

    [Theory]
    [MemberData(nameof(Invalid))]
    public void InvalidSettingIsRefused(string name)
    {
        var options = CreateInvalidOptions(name);
        var validate = options.Validate;

        validate.Should().Throw<ArgumentException>(name);
    }

    [Fact]
    public void AddressIsParsed()
    {
        var options = AmqpClientOptions.FromUri(new Uri("amqps://user:secret@broker:5999/shop")) with
        {
            ClientName = "x",
        };

        options.Endpoints.Should().Equal(new HareEndpoint("broker", 5999));
        options.VirtualHost.Should().Be("shop");
        options.Tls.Should().NotBeNull();
        options.ClientName.Should().Be("x");
        options.Validate();
    }

    [Fact(Timeout = 30_000)]
    public async Task LaterChangesToAListHaveNoEffectAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        List<HareEndpoint> endpoints = [new("first", 1)];
        await using var client = broker.CreateClient(options => options with
        {
            Endpoints = endpoints,
        });
        endpoints[0] = new HareEndpoint("second", 2);

        var connection = await client.GetConnectionAsync();

        connection.RemoteEndpoint.Host.Should().Be("first");
    }

    [Theory]
    [InlineData(0, 1)]
    [InlineData(1, 0)]
    [InlineData((1 << 20) + 1, 1)]
    public void ConsumerNeedsCreditAndWorkers(
        int credit,
        int concurrency)
    {
        var validate = new AmqpConsumerOptions("q")
        {
            Credit = credit,
            Concurrency = concurrency,
        }.Validate;

        validate.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void SqlAndPropertyFiltersExcludeEachOther()
    {
        var validate = new AmqpConsumerOptions("q")
        {
            SqlFilter = "TRUE",
            PropertiesFilter = new Core.Messages.AmqpMap
            {
                ["subject"] = "a",
            },
        }.Validate;

        validate.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void PublisherNeedsAWindow()
    {
        var validate = new AmqpPublisherOptions
        {
            MaxUnconfirmed = 0,
        }.Validate;

        validate.Should().Throw<ArgumentException>();
    }

    [Theory]
    [InlineData("a b/ü%", "/queues/a%20b%2F%C3%BC%25")]
    [InlineData("A-z_0.~", "/queues/A-z_0.~")]
    public void AddressIsPercentEncoded(
        string queue,
        string expected) =>
        AmqpAddress.Queue(queue).ToString().Should().Be(expected);

    [Fact]
    public void ExchangeAddressCanHaveAKey()
    {
        AmqpAddress.Exchange("e/1").ToString().Should().Be("/exchanges/e%2F1");
        AmqpAddress.Exchange("e", "k:1").ToString().Should().Be("/exchanges/e/k%3A1");
    }

    [Fact]
    public void QueueSettingsBecomeArguments()
    {
        var arguments = new AmqpQueueDefinition
        {
            Type = AmqpQueueType.Quorum,
            MessageTimeToLive = TimeSpan.FromSeconds(1),
            Expires = TimeSpan.FromSeconds(2),
            MaxLength = 3,
            MaxLengthBytes = 4,
            Overflow = AmqpQueueOverflow.RejectPublish,
            DeadLetterExchange = string.Empty,
            DeadLetterRoutingKey = "dead",
            DeliveryLimit = 5,
            IsSingleActiveConsumer = true,
            Arguments = new Core.Messages.AmqpMap
            {
                ["x-max-length"] = 30,
                ["x-more"] = "yes",
            },
        }.CreateArguments();

        arguments["x-queue-type"].AsString().Should().Be("quorum");
        arguments["x-message-ttl"].AsInt64().Should().Be(1000);
        arguments["x-expires"].AsInt64().Should().Be(2000);
        arguments["x-max-length"].AsInt64().Should().Be(30);
        arguments["x-max-length-bytes"].AsInt64().Should().Be(4);
        arguments["x-overflow"].AsString().Should().Be("reject-publish");
        arguments["x-dead-letter-exchange"].AsString().Should().BeEmpty();
        arguments["x-dead-letter-routing-key"].AsString().Should().Be("dead");
        arguments["x-delivery-limit"].AsInt64().Should().Be(5);
        arguments["x-single-active-consumer"].AsBoolean().Should().BeTrue();
        arguments["x-more"].AsString().Should().Be("yes");
        arguments.Count.Should().Be(11);
    }

    private static AmqpClientOptions CreateInvalidOptions(string name) =>
        name switch
        {
            "no endpoint" => new AmqpClientOptions
            {
                Endpoints = [],
            },
            "no mechanism" => new AmqpClientOptions
            {
                SaslMechanisms = [],
            },
            "no virtual host" => new AmqpClientOptions
            {
                VirtualHost = string.Empty,
            },
            "no name" => new AmqpClientOptions
            {
                ClientName = string.Empty,
            },
            "short heartbeat" => new AmqpClientOptions
            {
                Heartbeat = TimeSpan.FromMilliseconds(1),
            },
            "long heartbeat" => new AmqpClientOptions
            {
                Heartbeat = TimeSpan.FromDays(2),
            },
            "connect timeout" => new AmqpClientOptions
            {
                ConnectTimeout = TimeSpan.Zero,
            },
            "request timeout" => new AmqpClientOptions
            {
                RequestTimeout = TimeSpan.Zero,
            },
            "close timeout" => new AmqpClientOptions
            {
                CloseTimeout = TimeSpan.FromSeconds(-1),
            },
            "small frame" => new AmqpClientOptions
            {
                MaxFrameSize = 511,
            },
            "high water mark" => new AmqpClientOptions
            {
                OutputHighWaterMark = 0,
            },
            "send buffer" => new AmqpClientOptions
            {
                SendBufferSize = 0,
            },
            "receive buffer" => new AmqpClientOptions
            {
                ReceiveBufferSize = -1,
            },
            _ => throw new ArgumentOutOfRangeException(nameof(name), name, "Unknown invalid options case."),
        };
}
