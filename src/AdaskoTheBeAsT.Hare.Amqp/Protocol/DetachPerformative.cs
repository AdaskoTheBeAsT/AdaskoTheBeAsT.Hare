using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The end of a link.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct DetachPerformative(
    uint Handle,
    AmqpErrorInfo? Error)
{
    public static DetachPerformative Read(ref FieldReader fields)
    {
        var handle = fields.RequireUInt32("handle");
        fields.Skip();
        return new DetachPerformative(handle, AmqpErrorInfo.Read(ref fields));
    }
}
