using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.TestKit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>One connection of a <see cref="TestBroker"/>.</summary>
internal sealed class BrokerConnection
{
    private readonly TestBroker _broker;
    private readonly ConcurrentQueue<BrokerFrame> _frames = new();
    private readonly ConcurrentQueue<BrokerMessage> _messages = new();
    private readonly Dictionary<ushort, ulong> _sequences = [];
    private readonly TaskCompletionSource _ended = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private BrokerMessage? _message;
    private ulong _missing;

    public BrokerConnection(
        TestBroker broker,
        InMemoryTransport transport,
        int index)
    {
        _broker = broker;
        Transport = transport;
        Index = index;
    }

    public InMemoryTransport Transport { get; }

    public int Index { get; }

    public byte[] Greeting { get; private set; } = [];

    public IReadOnlyCollection<BrokerFrame> Frames => _frames;

    public IReadOnlyCollection<BrokerMessage> Messages => _messages;

    /// <summary>Gets the acknowledgements in the order of arrival, see <see cref="BrokerFrame.Settlement"/>.</summary>
    public string[] Settlements => [.. _frames.Select(frame => frame.Settlement).OfType<string>()];

    /// <summary>Gets a task that ends when the client has closed the connection.</summary>
    public Task Ended => _ended.Task;

    public void Send(byte[] data) => Transport.Broker.Send(data);

    /// <summary>Closes the socket without a protocol close.</summary>
    public void Drop() => Transport.Broker.Close();

    public BrokerFrame[] Sent(uint method) => [.. _frames.Where(frame => frame.Method == method)];

    /// <summary>Waits until the client has sent a method this many times and returns the last one.</summary>
    public async Task<BrokerFrame> WaitForAsync(
        uint method,
        int count = 1)
    {
        await Eventually.TrueAsync(
            () => Sent(method).Length >= count,
            $"the client sent {MethodIds.Describe(method)} often enough");
        return Sent(method)[count - 1];
    }

    public Task WaitForMessagesAsync(int count) =>
        Eventually.TrueAsync(() => _messages.Count >= count, "the client published enough messages");

    public Task WaitForSettlementsAsync(int count) =>
        Eventually.TrueAsync(() => Settlements.Length >= count, "the client settled enough messages");

    public async Task RunAsync()
    {
        try
        {
            if (await Transport.Broker.ReadExactlyAsync(8, CancellationToken.None) is not { } greeting)
            {
                return;
            }

            Greeting = greeting;
            _broker.OnGreeting(this);
            while (await ReadFrameAsync() is { } frame)
            {
                _frames.Enqueue(frame);
                OnFrame(frame);
            }
        }
        finally
        {
            _ended.TrySetResult();
        }
    }

    private async Task<BrokerFrame?> ReadFrameAsync()
    {
        if (await Transport.Broker.ReadExactlyAsync(FrameTypes.HeaderSize, CancellationToken.None) is not { } header)
        {
            return null;
        }

        var size = (int)BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(3));
        var rest = await Transport.Broker.ReadExactlyAsync(size + 1, CancellationToken.None);
        return rest is null
            ? null
            : new BrokerFrame(header[0], BinaryPrimitives.ReadUInt16BigEndian(header.AsSpan(1)), rest[..^1]);
    }

    private void OnFrame(BrokerFrame frame)
    {
        switch (frame.Type)
        {
            case FrameTypes.Method when frame.Method == MethodIds.BasicPublish:
                BeginMessage(frame);
                break;
            case FrameTypes.Method:
                if (frame.Method == MethodIds.ChannelOpen)
                {
                    _sequences.Remove(frame.Channel);
                }

                _broker.OnMethod(this, frame);
                break;
            case FrameTypes.Header when _message is not null:
                _missing = BinaryPrimitives.ReadUInt64BigEndian(frame.Payload.AsSpan(4));
                _message = _message with
                {
                    Header = frame.Payload,
                };
                EndMessage();
                break;
            case FrameTypes.Body when _message is not null:
                _missing -= (ulong)frame.Payload.Length;
                _message = _message with
                {
                    Body = [.. _message.Body, .. frame.Payload],
                };
                EndMessage();
                break;
            default:
                break;
        }
    }

    private void BeginMessage(BrokerFrame frame)
    {
        var arguments = frame.Arguments;
        _ = arguments.ReadUInt16();
        var sequence = _sequences.GetValueOrDefault(frame.Channel) + 1;
        _sequences[frame.Channel] = sequence;
        _message = new BrokerMessage(
            frame.Channel,
            sequence,
            arguments.ReadShortString(),
            arguments.ReadShortString(),
            arguments.ReadBit(),
            [],
            []);
    }

    private void EndMessage()
    {
        if (_missing != 0
            || _message is not { } message)
        {
            return;
        }

        _message = null;
        _messages.Enqueue(message);
        _broker.OnMessage(this, message);
    }
}
