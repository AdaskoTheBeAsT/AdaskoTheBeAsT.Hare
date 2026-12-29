using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test;

public sealed class OptionsTest
{
    private static readonly Func<Amqp091ClientOptions, Amqp091ClientOptions>[] WrongClientOptions =
    [
        static o => o with
        {
            Endpoints = [],
        },
        static o => o with
        {
            Endpoints = null!,
        },
        static o => o with
        {
            VirtualHost = null!,
        },
        static o => o with
        {
            Credentials = null!,
        },
        static o => o with
        {
            SaslMechanisms = [],
        },
        static o => o with
        {
            ReconnectPolicy = null!,
        },
        static o => o with
        {
            Heartbeat = TimeSpan.FromSeconds(-1),
        },
        static o => o with
        {
            Heartbeat = TimeSpan.FromSeconds(65536),
        },
        static o => o with
        {
            ConnectTimeout = TimeSpan.Zero,
        },
        static o => o with
        {
            RequestTimeout = Timeout.InfiniteTimeSpan,
        },
        static o => o with
        {
            CloseTimeout = TimeSpan.MaxValue,
        },
        static o => o with
        {
            OutputHighWaterMark = 0,
        },
        static o => o with
        {
            SendBufferSize = 0,
        },
        static o => o with
        {
            ReceiveBufferSize = -1,
        },
        static o => o with
        {
            MaxFrameSize = 4095,
        },
        static o => o with
        {
            MaxChannels = 0,
        },
        static o => o with
        {
            MaxChannels = 65536,
        },
        static o => o with
        {
            MaxMessageSize = 0,
        },
        static o => o with
        {
            MaxMessageSize = int.MaxValue,
        },
    ];

    private static readonly Func<Amqp091ConsumerOptions, Amqp091ConsumerOptions>[] WrongConsumerOptions =
    [
        static o => o with
        {
            Queue = string.Empty,
        },
        static o => o with
        {
            Queue = null!,
        },
        static o => o with
        {
            Prefetch = 0,
        },
        static o => o with
        {
            Concurrency = 0,
        },
        static o => o with
        {
            AcknowledgeMode = (Amqp091AcknowledgeMode)9,
        },
        static o => o with
        {
            OnHandlerError = (Amqp091HandlerErrorAction)9,
        },
        static o => o with
        {
            ConsumerTag = string.Empty,
        },
    ];

    [Fact]
    public void ChecksTheClientOptions()
    {
        var options = new Amqp091ClientOptions();

        options.Invoking(o => o.Validate()).Should().NotThrow();
        foreach (var change in WrongClientOptions)
        {
            change(options).Invoking(o => o.Validate()).Should().Throw<ArgumentException>();
        }
    }

    [Fact]
    public async Task ChecksTheConsumerOptionsAsync()
    {
        await using var client = new Amqp091Client(new Amqp091ClientOptions());
        var options = new Amqp091ConsumerOptions
        {
            Queue = "q",
        };

        options.Invoking(o => o.Validate()).Should().NotThrow();
        foreach (var change in WrongConsumerOptions)
        {
            await client.Invoking(c => c.ConsumeAsync(
                    change(options),
                    static (
                        _,
                        _) => ValueTask.CompletedTask))
                .Should()
                .ThrowAsync<ArgumentException>();
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData((1 << 20) + 1)]
    public void ChecksTheWindow(int maxUnconfirmed)
    {
        new Amqp091ChannelOptions
            {
                MaxUnconfirmed = maxUnconfirmed,
            }
            .Invoking(o => o.Validate())
            .Should()
            .Throw<ArgumentException>();
        new Amqp091PublisherOptions
            {
                MaxUnconfirmed = maxUnconfirmed,
            }
            .Invoking(o => o.Validate())
            .Should()
            .Throw<ArgumentException>();
    }

    [Fact]
    public async Task ReadsAnAddressAsync()
    {
        var options = Amqp091ClientOptions.FromUri(new Uri("amqps://user:p%40ss@example.org/a%2Fb"));

        options.Endpoints.Single().Should().Be(new HareEndpoint("example.org", 5671));
        options.VirtualHost.Should().Be("a/b");
        options.Tls.Should().NotBeNull();
        var credentials = await options.Credentials.GetCredentialsAsync(CancellationToken.None);
        (credentials.UserName, credentials.Password).Should().Be(("user", "p@ss"));
    }

    [Fact]
    public async Task UsesTheDefaultsForAShortAddressAsync()
    {
        var options = Amqp091ClientOptions.FromUri(new Uri("amqp://example.org:1234"));

        options.Endpoints.Single().Should().Be(new HareEndpoint("example.org", 1234));
        options.VirtualHost.Should().Be("/");
        options.Tls.Should().BeNull();
        var credentials = await options.Credentials.GetCredentialsAsync(CancellationToken.None);
        credentials.UserName.Should().Be("guest");
    }
}
