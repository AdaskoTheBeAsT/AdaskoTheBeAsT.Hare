namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>How a batch of messages is compressed. The values are those of the protocol.</summary>
public enum StreamCompression
{
    None = 0,
    GZip = 1,
    Snappy = 2,
    Lz4 = 3,
    Zstandard = 4,
}
