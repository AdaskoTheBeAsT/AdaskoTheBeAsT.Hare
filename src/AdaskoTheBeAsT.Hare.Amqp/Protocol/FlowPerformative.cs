using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The flow state of a session and, with a handle, of one of its links.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct FlowPerformative(
    uint? NextIncomingId,
    uint IncomingWindow,
    uint? Handle,
    uint? DeliveryCount,
    uint? LinkCredit,
    bool Drain,
    bool Echo,
    AmqpMap? Properties)
{
    public static FlowPerformative Read(ref FieldReader fields)
    {
        var nextIncomingId = fields.ReadUInt32();
        var incomingWindow = fields.RequireUInt32("incoming-window");
        fields.Skip(2);
        var handle = fields.ReadUInt32();
        var deliveryCount = fields.ReadUInt32();
        var linkCredit = fields.ReadUInt32();
        fields.Skip();
        var drain = fields.ReadBoolean() ?? false;
        var echo = fields.ReadBoolean() ?? false;
        return new FlowPerformative(
            nextIncomingId,
            incomingWindow,
            handle,
            deliveryCount,
            linkCredit,
            drain,
            echo,
            fields.ReadMap());
    }
}
