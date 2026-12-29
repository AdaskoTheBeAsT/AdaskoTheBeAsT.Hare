using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The description of a message part. The payload follows it in the frame.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct TransferPerformative(
    uint Handle,
    uint? DeliveryId,
    bool IsSettled,
    bool HasMore,
    bool IsAborted)
{
    public static TransferPerformative Read(ref FieldReader fields)
    {
        var handle = fields.RequireUInt32("handle");
        var deliveryId = fields.ReadUInt32();
        fields.Skip(2);
        var isSettled = fields.ReadBoolean() ?? false;
        var hasMore = fields.ReadBoolean() ?? false;
        fields.Skip(3);
        return new TransferPerformative(handle, deliveryId, isSettled, hasMore, fields.ReadBoolean() ?? false);
    }
}
