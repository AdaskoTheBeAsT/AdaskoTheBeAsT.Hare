using System;
using System.Buffers.Binary;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.TestKit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test.Broker;

/// <summary>A broker for one link that does not allocate for transfers and dispositions.</summary>
internal sealed class LoopbackBroker : ITransportFactory
{
    private const int FirstPosition = 16;
    private const int LastPosition = 21;

    // Accepts a range of messages on channel 0.
    private readonly byte[] _accepted = Convert.FromHexString(
        "0000001E02000000005315C0110541700000000070000000004100532445");

    private long _settled;

    public LoopbackBroker()
    {
        Transport = new LoopbackTransport(Answer);
    }

    public LoopbackTransport Transport { get; }

    /// <summary>Gets how many messages the client settled.</summary>
    public long Settled => Volatile.Read(ref _settled);

    public ValueTask<ITransport> ConnectAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken) =>
        ValueTask.FromResult<ITransport>(Transport);

    private static void Write(
        PooledBufferWriter answer,
        ulong code,
        params AmqpValue[] fields) =>
        answer.WriteBytes(BrokerFrame.Encode(channel: 0, code, fields));

    private static void WriteAttach(
        BrokerFrame frame,
        PooledBufferWriter answer)
    {
        var isClientSender = !frame[2].AsBoolean();
        Write(
            answer,
            PerformativeCode.Attach,
            frame[0],
            frame[1],
            isClientSender,
            frame[3],
            frame[4],
            frame[5],
            frame[6],
            AmqpValue.Null,
            AmqpValue.Null,
            isClientSender ? AmqpValue.Null : 0u);
        if (isClientSender)
        {
            Write(
                answer,
                PerformativeCode.Flow,
                0u,
                (uint)int.MaxValue,
                0u,
                (uint)int.MaxValue,
                0u,
                0u,
                (uint)int.MaxValue);
        }
    }

    private static void WriteHeader(
        ReadOnlySpan<byte> header,
        PooledBufferWriter answer)
    {
        answer.WriteBytes(header);
        if (header[4] == (byte)ProtocolId.Sasl)
        {
            Write(answer, PerformativeCode.SaslMechanisms, AmqpValue.FromSymbol("PLAIN"));
        }
    }

    private static void AnswerControl(
        BrokerFrame frame,
        PooledBufferWriter answer)
    {
        switch (frame.Code)
        {
            case PerformativeCode.SaslInit:
                Write(answer, PerformativeCode.SaslOutcome, (byte)0);
                break;
            case PerformativeCode.Open:
                Write(answer, PerformativeCode.Open, "loopback");
                break;
            case PerformativeCode.Begin:
                Write(answer, PerformativeCode.Begin, (ushort)0, 0u, (uint)int.MaxValue, (uint)int.MaxValue);
                break;
            case PerformativeCode.Attach:
                WriteAttach(frame, answer);
                break;
            case PerformativeCode.Detach:
                Write(answer, PerformativeCode.Detach, frame[0], true);
                break;
            case PerformativeCode.End or PerformativeCode.Close:
                Write(answer, frame.Code);
                break;
            default:
                break;
        }
    }

    private void Answer(
        ReadOnlyMemory<byte> written,
        PooledBufferWriter answer)
    {
        uint? first = null;
        uint last = 0;
        var position = 0;
        while (position < written.Length)
        {
            var rest = written[position..];
            if (InboundFrame.IsProtocolHeader(rest.Span))
            {
                position += InboundFrame.HeaderSize;
                WriteHeader(rest.Span[..InboundFrame.HeaderSize], answer);
                continue;
            }

            var frame = rest[..BinaryPrimitives.ReadInt32BigEndian(rest.Span)];
            position += frame.Length;
            var reader = new AmqpReader(frame.Span[InboundFrame.HeaderSize..]);
            var code = reader.ReadDescriptor();
            var fields = reader.ReadList(out _);
            switch (code)
            {
                case PerformativeCode.Transfer:
                    fields.Skip();
                    last = fields.ReadUInt32();
                    first ??= last;
                    break;
                case PerformativeCode.Disposition:
                    fields.Skip();
                    var start = fields.ReadUInt32();
                    Volatile.Write(ref _settled, _settled + fields.ReadUInt32() - start + 1);
                    break;
                case PerformativeCode.Flow:
                    // The client may always send and never gets more than its credit.
                    break;
                default:
                    AnswerControl(BrokerFrame.Parse(frame.ToArray()), answer);
                    break;
            }
        }

        if (first is { } value)
        {
            BinaryPrimitives.WriteUInt32BigEndian(_accepted.AsSpan(FirstPosition), value);
            BinaryPrimitives.WriteUInt32BigEndian(_accepted.AsSpan(LastPosition), last);
            answer.WriteBytes(_accepted);
        }
    }
}
