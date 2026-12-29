using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>A complete message. Whoever holds it must call <see cref="Release"/> exactly once.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct InboundMessage
{
    public InboundMessage(
        in ContentMethod method,
        BlockSegment properties,
        BlockSegment body)
    {
        Method = method;
        Properties = properties;
        Body = body;
    }

    public ContentMethod Method { get; }

    /// <summary>Gets the encoded properties, starting with their flags.</summary>
    public BlockSegment Properties { get; }

    public BlockSegment Body { get; }

    public void Release()
    {
        Properties.Release();
        Body.Release();
    }
}
