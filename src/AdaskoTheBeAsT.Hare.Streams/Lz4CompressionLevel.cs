namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Compression effort of <see cref="Lz4CompressionCodec"/>.</summary>
public enum Lz4CompressionLevel
{
    /// <summary>Standard fast LZ4 block compression.</summary>
    Fast = 0,

    /// <summary>Fast high-compression (LZ4 HC) mode.</summary>
    Level3 = 3,

    /// <summary>LZ4 HC level 4.</summary>
    Level4 = 4,

    /// <summary>LZ4 HC level 5.</summary>
    Level5 = 5,

    /// <summary>LZ4 HC level 6.</summary>
    Level6 = 6,

    /// <summary>LZ4 HC level 7.</summary>
    Level7 = 7,

    /// <summary>LZ4 HC level 8.</summary>
    Level8 = 8,

    /// <summary>Default LZ4 HC level.</summary>
    Level9 = 9,

    /// <summary>Optimal-parsing LZ4 HC level 10.</summary>
    Level10 = 10,

    /// <summary>Optimal-parsing LZ4 HC level 11.</summary>
    Level11 = 11,

    /// <summary>Maximum LZ4 HC compression.</summary>
    Level12 = 12,
}
