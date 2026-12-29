using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The link settings of the broker.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct AttachPerformative(
    string Name,
    uint Handle,
    bool IsReceiver,
    bool HasSource,
    AmqpMap? Filter,
    bool HasTarget,
    uint InitialDeliveryCount,
    ulong MaxMessageSize)
{
    private const int FieldsBeforeFilter = 7;

    public static AttachPerformative Read(ref FieldReader fields)
    {
        var name = fields.RequireText("name");
        var handle = fields.RequireUInt32("handle");
        var isReceiver = fields.RequireBoolean("role");
        fields.Skip(2);
        var hasSource = fields.TryReadDescribed(out _, out var source);
        AmqpMap? filter = null;
        if (hasSource)
        {
            source.Skip(FieldsBeforeFilter);
            filter = source.ReadMap();
        }

        var hasTarget = fields.TryReadDescribed(out _, out _);
        fields.Skip(2);
        return new AttachPerformative(
            name,
            handle,
            isReceiver,
            hasSource,
            filter,
            hasTarget,
            fields.ReadUInt32() ?? 0,
            fields.ReadUInt64() ?? 0);
    }
}
