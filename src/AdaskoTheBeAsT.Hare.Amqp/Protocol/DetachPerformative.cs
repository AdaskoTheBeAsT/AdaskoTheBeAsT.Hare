using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The end or suspension of a link.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct DetachPerformative(
    uint Handle,
    AmqpErrorInfo? Error,
    bool Closed = false)
{
    public static DetachPerformative Read(ref FieldReader fields)
    {
        var handle = fields.RequireUInt32("handle");
        var closed = fields.ReadBoolean() ?? false;
        return new DetachPerformative(handle, AmqpErrorInfo.Read(ref fields), closed);
    }
}
