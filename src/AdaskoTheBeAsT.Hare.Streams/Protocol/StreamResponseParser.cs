namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Reads the content of a successful response.</summary>
internal delegate TResult StreamResponseParser<out TResult>(ref StreamFrameReader reader);
