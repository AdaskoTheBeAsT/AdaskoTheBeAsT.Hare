using System.Buffers.Binary;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>A frame that the client sent. The body starts after the version.</summary>
internal sealed record ClientFrame(
    ushort Key,
    ushort Version,
    byte[] Body)
{
    public uint CorrelationId => BinaryPrimitives.ReadUInt32BigEndian(Body);

    public WireReader Read() => new(Body);

    /// <summary>Reads the fields behind the correlation id.</summary>
    public WireReader ReadRequest() => new(Body[4..]);
}
