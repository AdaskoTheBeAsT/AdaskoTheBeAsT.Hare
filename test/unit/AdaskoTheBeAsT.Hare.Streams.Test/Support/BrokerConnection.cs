using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.TestKit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>The broker side of one connection.</summary>
internal sealed class BrokerConnection
{
    private readonly TestBroker _broker;
    private readonly ConcurrentQueue<ClientFrame> _frames = new();
    private readonly ConcurrentDictionary<byte, string> _publisherKeys = new();
    private volatile bool _isEnded;

    public BrokerConnection(
        TestBroker broker,
        InMemoryTransport transport)
    {
        _broker = broker;
        Transport = transport;
    }

    public InMemoryTransport Transport { get; }

    /// <summary>Gets everything that the client sent so far.</summary>
    public IReadOnlyCollection<ClientFrame> Frames => _frames;

    /// <summary>Gets a value indicating whether the client closed the transport and everything was read.</summary>
    public bool IsEnded => _isEnded;

    public ClientFrame[] Get(ushort key) => [.. _frames.Where(frame => frame.Key == key)];

    /// <summary>Waits until the client sent this command the given number of times and returns the last of them.</summary>
    public async Task<ClientFrame> WaitForAsync(
        ushort key,
        int count = 1)
    {
        await Eventually.TrueAsync(() => Get(key).Length >= count, $"the client sends 0x{key:x4}");
        return Get(key)[count - 1];
    }

    public void Send(ReadOnlySpan<byte> frame) => Transport.Broker.Send(frame);

    public void Send(
        ushort key,
        WireWriter content,
        ushort version = 1) =>
        Send(WireWriter.Frame(key, content, version));

    public void Reply(
        ClientFrame request,
        ushort code,
        Action<WireWriter>? content = null) =>
        Send(BrokerScript.Respond(request, code, content));

    public void AnswerNormally(ClientFrame request)
    {
        foreach (var answer in _broker.Script.Answer(request))
        {
            Send(answer);
        }
    }

    public void Deliver(
        byte subscriptionId,
        TestChunk chunk) =>
        Deliver(subscriptionId, chunk.ToArray());

    public void Deliver(
        byte subscriptionId,
        byte[] chunk) =>
        Send(StreamCommandKey.Deliver, new WireWriter().U8(subscriptionId).Bytes(chunk));

    public void Confirm(
        byte publisherId,
        params ulong[] ids)
    {
        var writer = new WireWriter().U8(publisherId).U32((uint)ids.Length);
        foreach (var id in ids)
        {
            writer.U64(id);
        }

        Send(StreamCommandKey.PublishConfirm, writer);
    }

    public void Reject(
        byte publisherId,
        ulong id,
        ushort code) =>
        Send(StreamCommandKey.PublishError, new WireWriter().U8(publisherId).U32(1).U64(id).U16(code));

    public void UpdateConsumer(
        uint correlationId,
        byte subscriptionId,
        bool isActive) =>
        Send(
            StreamCommandKey.ConsumerUpdate,
            new WireWriter().U32(correlationId).U8(subscriptionId).U8(isActive ? (byte)1 : (byte)0));

    public void ReportUnavailable(string stream) =>
        Send(StreamCommandKey.MetadataUpdate, new WireWriter().U16(6).Str(stream));

    /// <summary>Ends the connection without a close frame.</summary>
    public void Drop() => Transport.Broker.Close();

    /// <summary>Plays the broker until the client is gone. An error of the script ends the connection.</summary>
    public async Task RunAsync()
    {
        try
        {
            while (await ReadFrameAsync() is { } frame)
            {
                _frames.Enqueue(frame);
                if (_broker.Intercept?.Invoke(this, frame) == true)
                {
                    continue;
                }

                Handle(frame);
                if (frame.Key == StreamCommandKey.Close)
                {
                    Drop();
                }
            }
        }
        finally
        {
            Drop();
            _isEnded = true;
        }
    }

    private static PublishedMessage ReadMessage(
        byte publisherId,
        WireReader reader,
        bool hasFilter)
    {
        var id = reader.U64();
        var filter = hasFilter ? reader.StrOrNull() : null;
        if (reader.Peek() < 0x80)
        {
            return new PublishedMessage(publisherId, id, filter, reader.Bytes((int)reader.U32()), 1, 0);
        }

        var compression = (reader.U8() >> 4) & 7;
        var count = reader.U16();
        reader.U32();
        return new PublishedMessage(publisherId, id, filter, reader.Bytes((int)reader.U32()), count, compression);
    }

    private async Task<ClientFrame?> ReadFrameAsync()
    {
        if (await Transport.Broker.ReadExactlyAsync(4, CancellationToken.None) is not { } size)
        {
            return null;
        }

        var content = await Transport.Broker.ReadExactlyAsync((int)new WireReader(size).U32(), CancellationToken.None);
        if (content is null)
        {
            return null;
        }

        var reader = new WireReader(content);
        return new ClientFrame(reader.U16(), reader.U16(), content[4..]);
    }

    private void Handle(ClientFrame frame)
    {
        switch (frame.Key)
        {
            case StreamCommandKey.DeclarePublisher:
                var declare = frame.ReadRequest();
                var publisherId = declare.U8();
                _publisherKeys[publisherId] = BrokerScript.KeyOf(declare.Str(), declare.Str());
                break;
            case StreamCommandKey.StoreOffset:
                var store = frame.Read();
                _broker.Script.StoredOffsets[BrokerScript.KeyOf(store.Str(), store.Str())] = store.U64();
                break;
            case StreamCommandKey.Publish:
                HandlePublish(frame);
                break;
            default:
                break;
        }

        AnswerNormally(frame);
    }

    private void HandlePublish(ClientFrame frame)
    {
        var reader = frame.Read();
        var publisherId = reader.U8();
        var messages = new PublishedMessage[reader.U32()];
        for (var i = 0; i < messages.Length; i++)
        {
            messages[i] = ReadMessage(publisherId, reader, frame.Version == 2);
        }

        _broker.Store(messages, _publisherKeys[publisherId]);
        if (_broker.IsConfirming)
        {
            Confirm(publisherId, [.. messages.Select(message => message.Id)]);
        }
    }
}
