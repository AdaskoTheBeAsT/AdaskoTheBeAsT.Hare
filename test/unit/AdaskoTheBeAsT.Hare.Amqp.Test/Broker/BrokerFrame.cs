using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Test.Broker;

/// <summary>A frame as the broker side sees it. The code 0 stands for a protocol header or an empty frame.</summary>
internal sealed class BrokerFrame
{
    private BrokerFrame(
        byte[] bytes,
        ushort channel,
        ulong code,
        IReadOnlyList<AmqpValue> fields,
        byte[] payload)
    {
        Bytes = bytes;
        Channel = channel;
        Code = code;
        Fields = fields;
        Payload = payload;
    }

    public byte[] Bytes { get; }

    public ushort Channel { get; }

    public ulong Code { get; }

    public IReadOnlyList<AmqpValue> Fields { get; }

    public byte[] Payload { get; }

    public AmqpValue this[int index] => index < Fields.Count ? Fields[index] : AmqpValue.Null;

    public static BrokerFrame Parse(byte[] bytes)
    {
        if (InboundFrame.IsProtocolHeader(bytes)
            || bytes.Length == InboundFrame.HeaderSize)
        {
            return new BrokerFrame(bytes, channel: 0, code: 0, [], []);
        }

        var reader = new AmqpReader(bytes.AsSpan(InboundFrame.HeaderSize));
        var performative = reader.ReadValue().AsDescribed();
        return new BrokerFrame(
            bytes,
            BinaryPrimitives.ReadUInt16BigEndian(bytes.AsSpan(6)),
            performative.Descriptor.AsUInt64(),
            performative.Value.AsList(),
            bytes[(InboundFrame.HeaderSize + reader.Position)..]);
    }

    public static byte[] Encode(
        ushort channel,
        ulong code,
        AmqpValue[] fields,
        byte[]? payload = null)
    {
        using var writer = new PooledBufferWriter();
        var isSasl = code is >= PerformativeCode.SaslMechanisms and <= PerformativeCode.SaslOutcome;
        var start = FrameWriter.Begin(writer, channel, isSasl ? InboundFrame.SaslType : InboundFrame.AmqpType);
        AmqpWriter.WriteValue(writer, Describe(code, fields));
        writer.WriteBytes(payload);
        FrameWriter.End(writer, start);
        return writer.WrittenSpan.ToArray();
    }

    public static AmqpValue Describe(
        ulong code,
        params AmqpValue[] fields) =>
        AmqpValue.FromDescribed(new AmqpDescribed(code, AmqpValue.FromList(fields)));

    public static AmqpValue Error(
        string condition,
        string? description = null,
        AmqpMap? details = null) =>
        Describe(PerformativeCode.Error, AmqpValue.FromSymbol(condition), description, details);
}
