using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The session settings of the broker.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct BeginPerformative(
    ushort? RemoteChannel,
    uint NextOutgoingId,
    uint IncomingWindow,
    uint HandleMax)
{
    public static BeginPerformative Read(ref FieldReader fields)
    {
        var remoteChannel = fields.ReadUInt16();
        var nextOutgoingId = fields.RequireUInt32("next-outgoing-id");
        var incomingWindow = fields.RequireUInt32("incoming-window");
        fields.Skip();
        return new BeginPerformative(
            remoteChannel,
            nextOutgoingId,
            incomingWindow,
            fields.ReadUInt32() ?? uint.MaxValue);
    }
}
