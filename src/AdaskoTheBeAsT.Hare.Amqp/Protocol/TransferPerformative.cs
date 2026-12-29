using System;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The description of a message part. The payload follows it in the frame.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct TransferPerformative(
    uint Handle,
    uint? DeliveryId,
    bool IsSettled,
    bool HasMore,
    bool IsAborted,
    bool IsResumed = false)
{
    public static TransferPerformative Read(ref FieldReader fields) => Read(ref fields, out _);

    public static TransferPerformative Read(
        ref FieldReader fields,
        out ReadOnlySpan<byte> deliveryTag)
    {
        var handle = fields.RequireUInt32("handle");
        var deliveryId = fields.ReadUInt32();
        deliveryTag = fields.ReadBinarySpan();
        fields.Skip();
        var isSettled = fields.ReadBoolean() ?? false;
        var hasMore = fields.ReadBoolean() ?? false;
        fields.Skip(2);
        var isResumed = fields.ReadBoolean() ?? false;
        var isAborted = fields.ReadBoolean() ?? false;
        return new TransferPerformative(handle, deliveryId, isSettled, hasMore, isAborted, isResumed);
    }
}
