namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Maximum uncompressed block size of an LZ4 frame.</summary>
public enum Lz4BlockSize
{
    /// <summary>64 KiB blocks (LZ4 frame block size identifier 4).</summary>
    Size64KiB = 0,

    /// <summary>256 KiB blocks (LZ4 frame block size identifier 5).</summary>
    Size256KiB = 1,

    /// <summary>1 MiB blocks (LZ4 frame block size identifier 6).</summary>
    Size1MiB = 2,

    /// <summary>4 MiB blocks (LZ4 frame block size identifier 7).</summary>
    Size4MiB = 3,
}
