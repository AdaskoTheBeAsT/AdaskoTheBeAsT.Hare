namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Parsed flags and limits from an LZ4 frame descriptor.</summary>
internal readonly record struct Lz4FrameDescriptor(
    bool IndependentBlocks,
    bool HasBlockChecksum,
    bool HasContentSize,
    bool HasContentChecksum,
    int BlockMaxSize,
    ulong ContentSize);
