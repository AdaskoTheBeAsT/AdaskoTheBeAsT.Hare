using System;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>
/// A contiguous slice of messages encoded under one output lock. Each message writes its method, header and body
/// frames back to back, matching <see cref="PublishFrame"/>.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal readonly ref struct PublishBatchFrame : IOutboundFrame
{
    private readonly ReadOnlySpan<Amqp091OutgoingMessage> _messages;
    private readonly ulong _firstSequence;
    private readonly int _maxFrameSize;
    private readonly ushort _channel;

    public PublishBatchFrame(
        ushort channel,
        ReadOnlySpan<Amqp091OutgoingMessage> messages,
        ulong firstSequence,
        int maxFrameSize)
    {
        _channel = channel;
        _messages = messages;
        _firstSequence = firstSequence;
        _maxFrameSize = maxFrameSize;
    }

    public void Write(PooledBufferWriter writer)
    {
        var hasConfirms = _firstSequence != 0;
        for (var i = 0; i < _messages.Length; i++)
        {
            ref readonly var message = ref _messages[i];
            var sequence = hasConfirms && message.Mandatory ? _firstSequence + (ulong)i : 0;
            PublishFrame.WriteMessage(writer, _channel, in message, sequence, _maxFrameSize);
        }
    }
}
