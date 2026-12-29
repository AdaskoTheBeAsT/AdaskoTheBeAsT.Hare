using System;
using System.Buffers.Binary;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Amqp.Test.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

/// <summary>Sends broken data on channel 0, where the management session is open.</summary>
public sealed class MalformedInputTest
{
    private const int TestTimeout = 60_000;

    [Theory(Timeout = TestTimeout)]
    [InlineData("a frame that is shorter than its header", "00000004 02000000")]
    [InlineData("a frame that is larger than allowed", "7fffffff 02000000")]
    [InlineData("a frame with a huge length", "ffffffff 02000000")]
    [InlineData("a data offset before the header end", "00000008 01000000")]
    [InlineData("a data offset behind the end", "00000008 04000000")]
    [InlineData("an unknown frame type", "0000000c 02020000 00531745")]
    [InlineData("a SASL frame", "0000000c 02010000 00531745")]
    [InlineData("a protocol header", "414d5150 00010000")]
    [InlineData("a body that is not described", "00000009 02000000 40")]
    [InlineData("an incomplete descriptor", "0000000a 02000000 0053")]
    [InlineData("an unknown performative", "0000000c 02000000 00539945")]
    [InlineData("a list that ends early", "0000000f 02000000 005313c0100b43")]
    [InlineData("a flow without a window", "0000000c 02000000 00531345")]
    [InlineData("a session nobody asked for", "00000014 02000005 005311c0 0705600005434343")]
    [InlineData("a second begin for the session", "00000014 02000000 005311c0 0705600000434343")]
    [InlineData("a link nobody asked for", "00000014 02000000 005312c0 0703a1017a520942")]
    [InlineData("a transfer on an unknown handle", "00000013 02000000 005314c0 06035209 4340")]
    [InlineData("a transfer on a link that sends", "00000012 02000000 005314c0 05034343 40")]
    [InlineData("a transfer without a delivery-id", "00000011 02000000 005314c0 03015201")]
    [InlineData("a range that ends before it starts", "00000014 02000000 005315c0 060341 52075206")]
    [InlineData("a wrong type for a field", "00000011 02000000 005313c0 0402a10178 43")]
    public async Task BrokenFrameClosesTheConnectionAsync(
        string name,
        string hex)
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var connection = await OpenSessionAsync(client);
        var bytes = FrameBytes.Parse(hex);
        if (bytes[0] == 0
            && bytes[3] > 8)
        {
            BinaryPrimitives.WriteInt32BigEndian(bytes, bytes.Length);
        }

        broker.Connection.SendRaw(bytes);

        await connection.Completion.WaitAsync(TimeSpan.FromSeconds(10));
        connection.CloseReason.Should().BeOfType<HareProtocolException>(name);
        (await client.Management.GetQueueAsync("missing")).Should().BeNull("the client connects again");
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData("0000000c 02000007 00531745")]
    [InlineData("0000000c 02000007 00531345")]
    [InlineData("00000008 02000000")]
    [InlineData("00000012 02000000 005315c0 0503425205 40")]
    public async Task LateOrEmptyFrameIsIgnoredAsync(string hex)
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var connection = await OpenSessionAsync(client);

        broker.Connection.SendRaw(FrameBytes.Parse(hex));

        await connection.Management.GetQueueAsync("missing");
        connection.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task EveryTruncatedFrameClosesTheConnectionAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        byte[][] samples = [CreateFlow(), CreateTransfer(), CreateDisposition()];
        foreach (var sample in samples)
        {
            // The payload of the transfer is not part of the performative.
            var end = ReferenceEquals(sample, samples[1]) ? sample.Length - 4 : sample.Length;
            for (var length = 9; length < end; length++)
            {
                var connection = await OpenSessionAsync(client);
                var bytes = sample[..length];
                BinaryPrimitives.WriteInt32BigEndian(bytes, length);

                broker.Connection.SendRaw(bytes);

                await connection.Completion.WaitAsync(TimeSpan.FromSeconds(10));
                connection.CloseReason.Should().BeOfType<HareProtocolException>();
            }
        }
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RandomDataNeverHangsAsync()
    {
        var refused = await Task.WhenAll(
            Enumerable.Range(0, 10)
                .Select(part => SendRandomDataAsync(part * 100, TestContext.Current.CancellationToken)));

        refused.Sum().Should().BeGreaterThan(300);
    }

    /// <summary>Sends broken frames to 100 connections and returns how many were refused as malformed.</summary>
    private static async Task<int> SendRandomDataAsync(
        int firstSeed,
        CancellationToken cancellationToken)
    {
        var broker = new FakeBroker(cancellationToken);
        await using var client = broker.CreateClient();
        byte[][] samples = [CreateFlow(), CreateTransfer(), CreateDisposition(), CreateAttach()];
        var refused = 0;
        for (var seed = firstSeed; seed < firstSeed + 100; seed++)
        {
            var random = new Random(seed);
            var connection = await OpenSessionAsync(client);
            var bytes = (byte[])samples[seed % samples.Length].Clone();
            for (var i = random.Next(1, 4); i > 0; i--)
            {
                bytes[random.Next(8, bytes.Length)] = (byte)random.Next(256);
            }

            if (seed % 5 == 0)
            {
                random.NextBytes(bytes);
            }

            broker.Connection.SendRaw(bytes);
            broker.Connection.Transport.Broker.Close();

            await connection.Completion.WaitAsync(TimeSpan.FromSeconds(10), cancellationToken);
            connection.CloseReason.Should().NotBeNull();
            refused += connection.CloseReason is HareProtocolException ? 1 : 0;
        }

        return refused;
    }

    private static async Task<AmqpConnection> OpenSessionAsync(AmqpClient client)
    {
        while (true)
        {
            var connection = await client.GetConnectionAsync();
            try
            {
                await connection.Management.GetQueueAsync("missing");
                return connection;
            }
            catch (HareException) when (!connection.IsOpen)
            {
                // The end of the previous connection was not known yet.
                await connection.Completion;
            }
        }
    }

    private static byte[] CreateFlow() =>
        BrokerFrame.Encode(0, PerformativeCode.Flow, [1u, 10u, 1u, 1000u, 0u, 1u, 10u, 0u, false, true]);

    private static byte[] CreateTransfer() =>
        BrokerFrame.Encode(
            0,
            PerformativeCode.Transfer,
            [
                1u, 1u, new byte[]
                {
                    1,
                },
                0u, true, false,
            ],
            [0x00, 0x53, 0x75, 0x40]);

    private static byte[] CreateDisposition() =>
        BrokerFrame.Encode(
            0,
            PerformativeCode.Disposition,
            [true, 1u, 2u, true, BrokerFrame.Describe(PerformativeCode.Rejected, BrokerFrame.Error("a", "b", []))]);

    private static byte[] CreateAttach() =>
        BrokerFrame.Encode(
            0,
            PerformativeCode.Attach,
            [
                "management-link-pair", 1u, false, (byte)1, (byte)0, BrokerFrame.Describe(PerformativeCode.Source, "a"),
                BrokerFrame.Describe(PerformativeCode.Target, "a"),
            ]);
}
