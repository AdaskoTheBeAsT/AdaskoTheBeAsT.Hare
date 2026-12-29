using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.TestKit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>A broker for allocation tests. It confirms each message and does not allocate for it.</summary>
internal sealed class LoopbackBroker : ITransportFactory
{
    private const int SizeLength = sizeof(uint);
    private const int BodyStart = SizeLength + (2 * sizeof(ushort));
    private const byte BatchFlag = 0x80;

    private readonly BrokerScript _script = new();
    private readonly List<LoopbackTransport> _transports = [];

    /// <summary>Gets the connection that was opened last.</summary>
    public LoopbackTransport Transport => _transports[^1];

    public ValueTask<ITransport> ConnectAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken)
    {
        var transport = new LoopbackTransport(Translate);
        _transports.Add(transport);
        return ValueTask.FromResult<ITransport>(transport);
    }

    private static void Confirm(
        ReadOnlySpan<byte> publish,
        PooledBufferWriter answer)
    {
        var count = BinaryPrimitives.ReadUInt32BigEndian(publish[1..]);
        answer.WriteUInt32((2 * sizeof(ushort)) + sizeof(byte) + sizeof(uint) + (count * sizeof(ulong)));
        answer.WriteUInt16(StreamCommandKey.PublishConfirm);
        answer.WriteUInt16(1);
        answer.WriteByte(publish[0]);
        answer.WriteUInt32(count);
        var entries = publish[(1 + sizeof(uint))..];
        while (!entries.IsEmpty)
        {
            answer.WriteBytes(entries[..sizeof(ulong)]);
            entries = entries[sizeof(ulong)..];

            // A batch has its type, two lengths and the message count before its content.
            var lengthPosition = (entries[0] & BatchFlag) == 0 ? 0 : 7;
            var length = (int)BinaryPrimitives.ReadUInt32BigEndian(entries[lengthPosition..]);
            entries = entries[(lengthPosition + sizeof(uint) + length)..];
        }
    }

    private void Translate(
        ReadOnlyMemory<byte> written,
        PooledBufferWriter answer)
    {
        while (!written.IsEmpty)
        {
            var length = SizeLength + (int)BinaryPrimitives.ReadUInt32BigEndian(written.Span);
            var frame = written[..length];
            var key = BinaryPrimitives.ReadUInt16BigEndian(frame.Span[SizeLength..]);
            if (key == StreamCommandKey.Publish)
            {
                Confirm(frame.Span[BodyStart..], answer);
            }
            else if (key != StreamCommandKey.Credit)
            {
                foreach (var data in _script.Answer(new ClientFrame(key, 1, frame[BodyStart..].ToArray())))
                {
                    answer.WriteBytes(data);
                }
            }

            written = written[length..];
        }
    }
}
