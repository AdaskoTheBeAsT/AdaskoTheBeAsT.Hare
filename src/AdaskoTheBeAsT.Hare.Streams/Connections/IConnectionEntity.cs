using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>
/// A producer or a consumer on a connection. The connection calls it on its read loop, so nothing here may block or
/// run code of the application.
/// </summary>
internal interface IConnectionEntity
{
    string Stream { get; }

    /// <summary>The broker removed the stream from this node, so the entity does not exist there any more.</summary>
    void OnStreamUnavailable(StreamResponseCode code);

    void OnConnectionLost(HareException reason);
}
