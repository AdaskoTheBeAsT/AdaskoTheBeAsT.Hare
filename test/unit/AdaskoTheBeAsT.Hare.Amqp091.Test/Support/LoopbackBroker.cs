using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.TestKit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>
/// A broker for allocation tests. It confirms each message and does not allocate for a message or a settlement.
/// </summary>
[SuppressMessage(
    "Design",
    "CA1001:Types that own disposable fields should be disposable",
    Justification = "The client disposes the transport.")]
internal sealed class LoopbackBroker : ITransportFactory
{
    private readonly Dictionary<uint, byte[]> _answers = new()
    {
        [MethodIds.ConnectionStartOk] = TestBroker.Tune(),
        [MethodIds.ConnectionOpen] =
            Wire.Method(0, MethodIds.ConnectionOpenOk, static w => w.WriteShortString(string.Empty)),
        [MethodIds.ConnectionClose] = Wire.Method(0, MethodIds.ConnectionCloseOk),
        [MethodIds.ChannelOpen] = Wire.Method(1, MethodIds.ChannelOpenOk, static w => w.WriteLongString(string.Empty)),
        [MethodIds.ChannelClose] = Wire.Method(1, MethodIds.ChannelCloseOk),
        [MethodIds.ConfirmSelect] = Wire.Method(1, MethodIds.ConfirmSelectOk),
        [MethodIds.BasicQos] = Wire.Method(1, MethodIds.BasicQosOk),
        [MethodIds.BasicConsume] = Wire.Method(1, MethodIds.BasicConsumeOk, static w => w.WriteShortString("c")),
        [MethodIds.BasicCancel] = Wire.Method(1, MethodIds.BasicCancelOk, static w => w.WriteShortString("c")),
    };

    private readonly byte[] _confirm = Wire.Answer(1, isAccepted: true, 0);
    private LoopbackTransport? _transport;
    private ulong _published;
    private int _settled;

    public LoopbackTransport Transport => _transport ?? throw new InvalidOperationException("Nobody has connected.");

    /// <summary>Gets the number of deliveries that the client has settled.</summary>
    public int Settled => Volatile.Read(ref _settled);

    public ValueTask<ITransport> ConnectAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken)
    {
        _transport = new LoopbackTransport(Translate);
        return ValueTask.FromResult<ITransport>(_transport);
    }

    private void Translate(
        ReadOnlyMemory<byte> written,
        PooledBufferWriter answer)
    {
        var data = written.Span;
        if (data.StartsWith("AMQP"u8))
        {
            answer.WriteBytes(TestBroker.Start());
            return;
        }

        // The client writes whole frames, and the test messages are too small to fill its output buffer.
        while (!data.IsEmpty)
        {
            var length = (int)BinaryPrimitives.ReadUInt32BigEndian(data[3..]) + FrameTypes.Overhead;
            if (data[0] == FrameTypes.Method)
            {
                OnMethod(BinaryPrimitives.ReadUInt32BigEndian(data[FrameTypes.HeaderSize..]), answer);
            }

            data = data[length..];
        }
    }

    private void OnMethod(
        uint method,
        PooledBufferWriter answer)
    {
        if (method == MethodIds.BasicPublish)
        {
            BinaryPrimitives.WriteUInt64BigEndian(_confirm.AsSpan(FrameTypes.HeaderSize + sizeof(uint)), ++_published);
            answer.WriteBytes(_confirm);
        }
        else if (method == MethodIds.BasicAck)
        {
            Interlocked.Increment(ref _settled);
        }
        else if (_answers.TryGetValue(method, out var data))
        {
            answer.WriteBytes(data);
        }
        else if (method != MethodIds.ConnectionTuneOk)
        {
            throw new InvalidOperationException($"No answer for {MethodIds.Describe(method)}.");
        }
    }
}
