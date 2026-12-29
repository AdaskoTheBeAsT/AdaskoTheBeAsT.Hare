using System.Collections.Generic;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>The content of a subscribe request. The start is written like in <see cref="WireReader.OffsetSpec"/>.</summary>
internal sealed record SubscribeRequest(
    byte Id,
    string Stream,
    string Start,
    ushort Credit,
    IReadOnlyList<string> Properties)
{
    public static SubscribeRequest Read(ClientFrame frame)
    {
        var reader = frame.ReadRequest();
        var id = reader.U8();
        var stream = reader.Str();
        var start = reader.OffsetSpec();
        var credit = reader.U16();
        var properties = new string[reader.U32()];
        for (var i = 0; i < properties.Length; i++)
        {
            properties[i] = $"{reader.Str()}={reader.Str()}";
        }

        return new SubscribeRequest(id, stream, start, credit, properties);
    }
}
