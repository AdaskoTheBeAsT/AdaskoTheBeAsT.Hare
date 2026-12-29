using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>
/// Settles deliveries. Consecutive deliveries with the same outcome share one frame, so the positions of the range in
/// the frame are fixed.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct DispositionFrame : ICoalescingFrame
{
    private const int ListCodePosition = 11;
    private const int FirstPosition = 16;
    private const int LastPosition = 21;
    private const int StatePosition = 26;
    private const int MaximumStateLength = 8;
    private const int FieldCount = 5;

    private readonly ushort _channel;
    private readonly uint _first;
    private readonly uint _last;
    private readonly SettleAction _action;
    private readonly AmqpMap? _annotations;
    private readonly int _maxFrameSize;

    public DispositionFrame(
        object source,
        ushort channel,
        uint deliveryId,
        SettleAction action,
        AmqpMap? annotations,
        int maxFrameSize)
        : this(source, channel, deliveryId, deliveryId, action, annotations, maxFrameSize)
    {
    }

    public DispositionFrame(
        object source,
        ushort channel,
        uint first,
        uint last,
        SettleAction action,
        AmqpMap? annotations,
        int maxFrameSize)
    {
        Source = source;
        _channel = channel;
        _first = first;
        _last = last;
        _action = action;
        _annotations = annotations;
        _maxFrameSize = maxFrameSize;
    }

    public object Source { get; }

    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, _channel);
        AmqpWriter.WriteDescriptor(writer, PerformativeCode.Disposition);
        if (_annotations is not null)
        {
            WriteWithAnnotations(writer);
        }
        else
        {
            Span<byte> state = stackalloc byte[MaximumStateLength];
            state = state[..GetState(state)];
            writer.WriteByte(FrameWriter.List8);
            writer.WriteByte((byte)(StatePosition - ListCodePosition - 2 + state.Length));
            writer.WriteByte(FieldCount);
            WriteRange(writer);
            writer.WriteBytes(state);
        }

        FrameWriter.EndLimited(writer, frame, _maxFrameSize);
    }

    public bool TryAppend(
        PooledBufferWriter writer,
        int frameStart)
    {
        if (_annotations is not null)
        {
            return false;
        }

        Span<byte> state = stackalloc byte[MaximumStateLength];
        state = state[..GetState(state)];
        var frame = writer.GetWritten(frameStart, writer.WrittenCount - frameStart);
        if (frame[ListCodePosition] != FrameWriter.List8
            || !frame[StatePosition..].SequenceEqual(state))
        {
            return false;
        }

        if (_first == unchecked(BinaryPrimitives.ReadUInt32BigEndian(frame[LastPosition..]) + 1))
        {
            BinaryPrimitives.WriteUInt32BigEndian(frame[LastPosition..], _last);
            return true;
        }

        if (_last == unchecked(BinaryPrimitives.ReadUInt32BigEndian(frame[FirstPosition..]) - 1))
        {
            BinaryPrimitives.WriteUInt32BigEndian(frame[FirstPosition..], _first);
            return true;
        }

        return false;
    }

    private void WriteRange(PooledBufferWriter writer)
    {
        // The role of the receiver is true.
        writer.WriteByte(FrameWriter.True);
        writer.WriteByte(FrameWriter.UInt32);
        writer.WriteUInt32(_first);
        writer.WriteByte(FrameWriter.UInt32);
        writer.WriteUInt32(_last);
        writer.WriteByte(FrameWriter.True);
    }

    private void WriteWithAnnotations(PooledBufferWriter writer)
    {
        var list = AmqpWriter.BeginList(writer);
        WriteRange(writer);
        var state = FrameWriter.BeginPerformative(writer, PerformativeCode.Modified);
        var isDiscard = _action == SettleAction.Discard;
        AmqpWriter.WriteBoolean(writer, isDiscard || _action == SettleAction.Fail);
        AmqpWriter.WriteBoolean(writer, isDiscard);
        AmqpWriter.WriteSymbolKeyedMap(writer, _annotations!);
        AmqpWriter.EndCompound(writer, state, itemCount: 3);
        AmqpWriter.EndCompound(writer, list, FieldCount);
    }

    private int GetState(Span<byte> destination)
    {
        ReadOnlySpan<byte> state = _action switch
        {
            SettleAction.Accept =>
                [FrameWriter.Described, FrameWriter.SmallULong, (byte)PerformativeCode.Accepted, FrameWriter.List0],
            SettleAction.Discard =>
                [FrameWriter.Described, FrameWriter.SmallULong, (byte)PerformativeCode.Rejected, FrameWriter.List0],
            SettleAction.Release =>
                [FrameWriter.Described, FrameWriter.SmallULong, (byte)PerformativeCode.Released, FrameWriter.List0],
            _ =>
            [
                FrameWriter.Described, FrameWriter.SmallULong, (byte)PerformativeCode.Modified,
                FrameWriter.List8, 3, 2, FrameWriter.True, FrameWriter.False,
            ],
        };
        state.CopyTo(destination);
        return state.Length;
    }
}
