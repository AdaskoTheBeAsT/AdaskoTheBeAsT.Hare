using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Channels;

public sealed class PublishTest
{
    private static readonly byte[] Body = "body"u8.ToArray();

    [Fact(Timeout = Limits.Test)]
    public async Task ReturnsWhenTheBrokerHasAcceptedTheMessageAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                _,
                _) =>
            {
            },
        };
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var large = Enumerable.Range(0, 300_000).Select(i => (byte)(i * 7)).ToArray();

        var publishing = channel.PublishAsync(
                "e",
                "k",
                large,
                new Amqp091Properties
                {
                    MessageId = "1",
                })
            .AsTask();
        await broker.Connection.WaitForMessagesAsync(1);
        publishing.IsCompleted.Should().BeFalse();
        broker.Connection.Send(Wire.Answer(1, isAccepted: true, 1));
        await publishing;

        var message = broker.Connection.Messages.Single();
        (message.Exchange, message.RoutingKey, message.Mandatory).Should().Be(("e", "k", false));
        message.Body.Should().Equal(large);
        var properties = PropertiesCodec.Read(message.Header.AsSpan(12), out var sequence);
        properties.MessageId.Should().Be("1");
        sequence.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReportsARefusedMessageAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                c,
                m) => c.Send(Wire.Answer(m.Channel, isAccepted: false, m.Sequence)),
        };
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);

        await channel.Invoking(async c => await c.PublishAsync("e", "k", Body))
            .Should()
            .ThrowExactlyAsync<PublishRejectedException>();
        channel.IsOpen.Should().BeTrue();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(4)]
    [InlineData(0)]
    public async Task OneAnswerCanSettleManyMessagesAsync(ulong through)
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                _,
                _) =>
            {
            },
        };
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var all = Enumerable.Range(0, 5).Select(_ => channel.PublishAsync("e", "k", Body).AsTask()).ToArray();
        await broker.Connection.WaitForMessagesAsync(5);

        broker.Connection.Send(Wire.Answer(1, isAccepted: false, 2));
        broker.Connection.Send(Wire.Answer(1, isAccepted: true, through, multiple: true));

        await all[1].Invoking(t => t).Should().ThrowAsync<PublishRejectedException>();
        await Task.WhenAll(all[0], all[2], all[3]);
        if (through == 0)
        {
            await all[4];
        }
        else
        {
            all[4].IsCompleted.Should().BeFalse();
            broker.Connection.Send(Wire.Answer(1, isAccepted: true, 5));
            await all[4];
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReportsAReturnedMessageAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                c,
                m) => ReturnAndConfirm(c, m),
        };
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);

        var error = await channel
            .Invoking(async c => await c.PublishAsync("e", "k", Body, mandatory: true))
            .Should()
            .ThrowAsync<Amqp091MessageReturnedException>();

        (error.Which.ReplyCode, error.Which.ReplyText, error.Which.Exchange, error.Which.RoutingKey)
            .Should()
            .Be((312, "NO_ROUTE", "e", "k"));
        broker.OnMessage = static (
            c,
            m) => c.Send(Wire.Answer(m.Channel, isAccepted: true, m.Sequence));
        await channel.PublishAsync("e", "k", Body, mandatory: true);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task FindsTheReturnedOnesAmongEqualMessagesAsync()
    {
        var returned = new ConcurrentDictionary<ulong, bool>();
        var broker = new TestBroker
        {
            OnMessage = (
                c,
                m) =>
            {
                if (m.Sequence % 3 == 0)
                {
                    returned[m.Sequence] = true;
                    ReturnAndConfirm(c, m);
                }
                else
                {
                    c.Send(Wire.Answer(m.Channel, isAccepted: true, m.Sequence));
                }
            },
        };
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var headers = new Amqp091Properties
        {
            Headers = new AmqpMap
            {
                {
                    "own", 1
                },
            },
        };

        var results = await Task.WhenAll(
            Enumerable.Range(0, 300)
                .Select(i => Task.Run(async () =>
                {
                    try
                    {
                        await channel.PublishAsync("e", "k", Body, i % 2 == 0 ? headers : null, mandatory: true);
                        return true;
                    }
                    catch (Amqp091MessageReturnedException)
                    {
                        return false;
                    }
                })));

        results.Count(isAccepted => !isAccepted).Should().Be(100);
        returned.Should().HaveCount(100);
        headers.Headers.Count.Should().Be(1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task LogsAReturnedMessageWithoutConfirmsAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                c,
                m) => c.Send(Wire.Return(m)),
        };
        using var log = new RecordingLoggerFactory();
        await using var client = broker.CreateClient(loggerFactory: log);
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync(
            new Amqp091ChannelOptions
            {
                PublisherConfirms = false,
            });

        var publishing = channel.PublishAsync("e", "k", Body, mandatory: true);

        publishing.IsCompletedSuccessfully.Should().BeTrue();
        await publishing;
        await Eventually.TrueAsync(() => log.Texts(212).Length == 1, "the return was logged");
        broker.Connection.Sent(MethodIds.ConfirmSelect).Should().BeEmpty();
        PropertiesCodec.Read(broker.Connection.Messages.Single().Header.AsSpan(12), out var sequence);
        sequence.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABatchWaitsForAllMessagesAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync(
            new Amqp091ChannelOptions
            {
                MaxUnconfirmed = 16,
            });

        await channel.PublishAsync(CreateBatch(1000));
        await channel.PublishAsync(ReadOnlyMemory<Amqp091OutgoingMessage>.Empty);

        broker.Connection.Messages.Select(m => m.RoutingKey)
            .Should()
            .Equal(CreateBatch(1000).Select(m => m.RoutingKey));
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABatchFailsWhenOneMessageFailsAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                c,
                m) =>
            {
                if (m.Sequence == 5)
                {
                    ReturnAndConfirm(c, m);
                }
                else
                {
                    c.Send(Wire.Answer(m.Channel, isAccepted: m.Sequence != 15, m.Sequence));
                }
            },
        };
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);

        await channel.Invoking(async c => await c.PublishAsync(CreateBatch(10)))
            .Should()
            .ThrowAsync<Amqp091MessageReturnedException>();
        await channel.Invoking(async c => await c.PublishAsync(CreateBatch(10)))
            .Should()
            .ThrowExactlyAsync<PublishRejectedException>();
        await channel.PublishAsync(CreateBatch(10));
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABatchThatWasInterruptedHasAnUnknownOutcomeAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                c,
                m) =>
            {
                if (m.Sequence == 10)
                {
                    c.Drop();
                }
            },
        };
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync(
            new Amqp091ChannelOptions
            {
                MaxUnconfirmed = 10,
            });

        await channel.Invoking(async c => await c.PublishAsync(CreateBatch(100)))
            .Should()
            .ThrowAsync<PublishOutcomeUnknownException>();
        await channel.Invoking(async c => await c.PublishAsync(CreateBatch(100)))
            .Should()
            .ThrowAsync<ConnectionClosedException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task WaitsWhenTheWindowIsFullAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                _,
                _) =>
            {
            },
        };
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync(
            new Amqp091ChannelOptions
            {
                MaxUnconfirmed = 10,
            });
        using var source = new CancellationTokenSource();
        var all = Enumerable.Range(0, 20)
            .Select(i => channel.PublishAsync("e", "k", Body, cancellationToken: i == 15 ? source.Token : default)
                .AsTask())
            .ToArray();
        await broker.Connection.WaitForMessagesAsync(10);

        await source.CancelAsync();
        await all[15].Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        await Task.Delay(50);
        broker.Connection.Messages.Should().HaveCount(10);
        broker.OnMessage = static (
            c,
            m) => c.Send(Wire.Answer(m.Channel, isAccepted: true, m.Sequence));
        broker.Connection.Send(Wire.Answer(1, isAccepted: true, 10, multiple: true));
        await Task.WhenAll(
            all.Where((
                _,
                i) => i != 15));

        broker.Connection.Messages.Should().HaveCount(19);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task CancellationStopsOnlyTheWaitAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                _,
                _) =>
            {
            },
        };
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        using var source = new CancellationTokenSource();
        var publishing = channel.PublishAsync("e", "k", Body, cancellationToken: source.Token).AsTask();
        await broker.Connection.WaitForMessagesAsync(1);

        await source.CancelAsync();
        await publishing.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        broker.OnMessage = static (
            c,
            m) => c.Send(Wire.Answer(m.Channel, isAccepted: true, m.Sequence, multiple: true));

        await channel.PublishAsync("e", "k", Body);
        channel.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ALostConnectionTellsSentFromUnsentMessagesAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                _,
                _) =>
            {
            },
        };
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync(
            new Amqp091ChannelOptions
            {
                MaxUnconfirmed = 1,
            });
        var sent = channel.PublishAsync("e", "k", Body).AsTask();
        var waiting = channel.PublishAsync("e", "k", Body).AsTask();
        await broker.Connection.WaitForMessagesAsync(1);

        broker.Connection.Drop();

        await sent.Invoking(t => t).Should().ThrowAsync<PublishOutcomeUnknownException>();
        await waiting.Invoking(t => t).Should().ThrowAsync<ConnectionClosedException>();
        await channel.Invoking(async c => await c.PublishAsync("e", "k", Body))
            .Should()
            .ThrowAsync<ConnectionClosedException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABrokerErrorFailsTheOpenPublishesAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                c,
                m) =>
            {
                if (m.Sequence == 3)
                {
                    c.Send(Wire.Close(m.Channel, 404, "NOT_FOUND - no exchange 'e'", MethodIds.BasicPublish));
                }
            },
        };
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);

        var all = Enumerable.Range(0, 3).Select(_ => channel.PublishAsync("e", "k", Body).AsTask()).ToArray();

        foreach (var publishing in all)
        {
            (await publishing.Invoking(t => t).Should().ThrowAsync<Amqp091BrokerException>()).Which.Code.Should()
                .Be(404);
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task CloseWaitsForOpenConfirmsAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                _,
                _) =>
            {
            },
        };
        await using var client = broker.CreateClient();
        var channel = await OpenAsync(client);
        var publishing = channel.PublishAsync("e", "k", Body).AsTask();
        await broker.Connection.WaitForMessagesAsync(1);

        var closing = channel.DisposeAsync().AsTask();
        await Eventually.TrueAsync(() => IsStopped(channel), "the channel refuses new messages");
        broker.Connection.Sent(MethodIds.ChannelClose).Should().BeEmpty();
        broker.Connection.Send(Wire.Answer(1, isAccepted: true, 1));

        await publishing;
        await closing;
        broker.Connection.Sent(MethodIds.ChannelClose).Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task CloseReportsAnUnknownOutcomeWhenConfirmsDoNotArriveAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                _,
                _) =>
            {
            },
        };
        await using var client = broker.CreateClient(o => o with
        {
            CloseTimeout = TimeSpan.FromMilliseconds(100),
        });
        var channel = await OpenAsync(client);
        var publishing = channel.PublishAsync("e", "k", Body).AsTask();

        await channel.DisposeAsync();

        await publishing.Invoking(t => t).Should().ThrowAsync<PublishOutcomeUnknownException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task WaitsWhileTheConnectionIsBlockedAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync();
        broker.On(
            MethodIds.BasicGet,
            (
                c,
                f) => c.Send(Wire.GetOk(f.Channel, 1, [])));
        await channel.GetAsync("q");
        broker.Connection.Send(Wire.Method(0, MethodIds.ConnectionBlocked, w => w.WriteShortString("low on memory")));
        await Eventually.TrueAsync(() => connection.IsBlocked, "the connection is blocked");
        connection.BlockedReason.Should().Be("low on memory");
        using var source = new CancellationTokenSource();

        var publishing = channel.PublishAsync("e", "k", Body).AsTask();
        var canceled = channel.PublishAsync("e", "k", Body, cancellationToken: source.Token).AsTask();
        await source.CancelAsync();
        await canceled.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        channel.Ack(1);
        await broker.Connection.WaitForAsync(MethodIds.BasicAck);
        broker.Connection.Messages.Should().BeEmpty();
        broker.Connection.Send(Wire.Method(0, MethodIds.ConnectionUnblocked));

        await publishing;
        connection.IsBlocked.Should().BeFalse();
        connection.BlockedReason.Should().BeNull();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ALostConnectionEndsTheWaitOfABlockedPublishAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync();
        broker.Connection.Send(Wire.Method(0, MethodIds.ConnectionBlocked, w => w.WriteShortString("disk")));
        await Eventually.TrueAsync(() => connection.IsBlocked, "the connection is blocked");
        var publishing = channel.PublishAsync("e", "k", Body).AsTask();

        broker.Connection.Drop();

        await publishing.Invoking(t => t).Should().ThrowAsync<ConnectionClosedException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ObeysTheFlowMethodOfTheChannelAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync();
        await using var other = await connection.OpenChannelAsync();
        broker.Connection.Send(Wire.Method(1, MethodIds.ChannelFlow, w => w.WriteByte(0)));
        (await broker.Connection.WaitForAsync(MethodIds.ChannelFlowOk)).Payload[4].Should().Be(0);

        var publishing = channel.PublishAsync("e", "paused", Body).AsTask();
        await other.PublishAsync("e", nameof(other), Body);
        broker.Connection.Messages.Should().ContainSingle();
        broker.Connection.Send(Wire.Method(1, MethodIds.ChannelFlow, w => w.WriteByte(1)));

        await publishing;
        (await broker.Connection.WaitForAsync(MethodIds.ChannelFlowOk, 2)).Payload[4].Should().Be(1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AMessageThatCannotBeEncodedDoesNotUseUpTheWindowAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync(
            new Amqp091ChannelOptions
            {
                MaxUnconfirmed = 2,
            });
        for (var i = 0; i < 10; i++)
        {
            await channel.Invoking(async c => await c.PublishAsync("e", new string('k', 256), Body))
                .Should()
                .ThrowAsync<ArgumentException>();
        }

        await channel.PublishAsync("e", "k", Body);
        await channel.PublishAsync("e", "k", Body);

        broker.Connection.Messages.Select(m => m.Sequence).Should().Equal(1, 2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABatchWithAnUnencodableMessageDoesNotUseUpTheWindowAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync(
            new Amqp091ChannelOptions
            {
                MaxUnconfirmed = 4,
            });
        Amqp091OutgoingMessage[] badBatch =
        [
            new("e", "ok", Body),
            new("e", new string('k', 256), Body),
            new("e", "ok2", Body),
        ];

        for (var i = 0; i < 4; i++)
        {
            await channel.Invoking(async c => await c.PublishAsync(badBatch))
                .Should()
                .ThrowAsync<ArgumentException>();
        }

        await channel.PublishAsync(CreateBatch(4));

        broker.Connection.Messages.Select(m => m.Sequence).Should().Equal(1, 2, 3, 4);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task WaitsForASlowNetworkInsteadOfBufferingAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient(o => o with
        {
            OutputHighWaterMark = 10_000,
        });
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync(
            new Amqp091ChannelOptions
            {
                PublisherConfirms = false,
            });
        var network = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.Connection.Transport.BlockWritesUntil(network.Task);

        var all = Enumerable.Range(0, 100)
            .Select(_ => channel.PublishAsync("e", "k", new byte[1000]).AsTask())
            .ToArray();
        all.Count(t => t.IsCompleted).Should().BeInRange(5, 30);
        network.SetResult();

        await Task.WhenAll(all);
        await broker.Connection.WaitForMessagesAsync(100);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ManyThreadsCanShareAChannelAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync(
            new Amqp091ChannelOptions
            {
                MaxUnconfirmed = 100,
            });

        await Task.WhenAll(
            Enumerable.Range(0, 32)
                .Select(worker => Task.Run(async () =>
                {
                    for (var i = 0; i < 300; i++)
                    {
                        await channel.PublishAsync(
                            "e",
                            "k",
                            Encoding.ASCII.GetBytes(Names.Of(Names.Of(nameof(worker), worker), i)));
                    }
                })));

        broker.Connection.Messages.Should().HaveCount(9600);
        broker.Connection.Messages.GroupBy(m => Encoding.ASCII.GetString(m.Body)[..11], StringComparer.Ordinal)
            .Should()
            .OnlyContain(group => group.Select(m => Encoding.ASCII.GetString(m.Body))
                .SequenceEqual(group.Select(m => Encoding.ASCII.GetString(m.Body)).Order(StringComparer.Ordinal)));
    }

    private static bool IsStopped(Amqp091Channel channel)
    {
        try
        {
            using var canceled = new CancellationTokenSource(TimeSpan.FromMilliseconds(20));
            var publishing = channel.PublishAsync("e", "probe", Body, cancellationToken: canceled.Token);
            return publishing.IsFaulted;
        }
        catch (ConnectionClosedException)
        {
            return true;
        }
    }

    private static void ReturnAndConfirm(
        BrokerConnection connection,
        BrokerMessage message)
    {
        connection.Send(Wire.Return(message));
        connection.Send(Wire.Answer(message.Channel, isAccepted: true, message.Sequence));
    }

    private static Amqp091OutgoingMessage[] CreateBatch(int count) =>
    [
        .. Enumerable.Range(0, count)
            .Select(i => new Amqp091OutgoingMessage("e", Names.Of("key", i), Body, Mandatory: true)),
    ];

    private static async Task<Amqp091Channel> OpenAsync(Amqp091Client client) =>
        await (await client.GetConnectionAsync()).OpenChannelAsync();
}
