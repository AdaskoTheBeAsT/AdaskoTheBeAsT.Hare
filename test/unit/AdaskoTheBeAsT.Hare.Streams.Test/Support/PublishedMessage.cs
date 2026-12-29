using System.Text;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>One entry of a publish frame. A batch is one entry with a header.</summary>
internal sealed record PublishedMessage(
    byte PublisherId,
    ulong Id,
    string? Filter,
    byte[] Content,
    int BatchCount,
    int Compression)
{
    public string Text => Encoding.UTF8.GetString(AmqpMessageView.Parse(Content).Body.Span);
}
