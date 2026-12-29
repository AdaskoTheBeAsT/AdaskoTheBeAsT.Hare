using System;

namespace AdaskoTheBeAsT.Hare.Core.Transport;

/// <summary>Settings of <see cref="SocketTransportFactory"/>.</summary>
public sealed class SocketTransportOptions
{
    /// <summary>Gets the TLS settings, or <see langword="null"/> for a plain connection.</summary>
    public TlsOptions? Tls { get; init; }

    /// <summary>
    /// Gets the size of the operating system send buffer. With <see langword="null"/> it is 1 MiB on Windows, where the
    /// system default is only 64 KiB, and the system chooses it everywhere else.
    /// </summary>
    public int? SendBufferSize { get; init; }

    /// <summary>
    /// Gets the size of the operating system receive buffer. The default is the same as for
    /// <see cref="SendBufferSize"/>.
    /// </summary>
    public int? ReceiveBufferSize { get; init; }

    /// <summary>Throws an <see cref="ArgumentException"/> when a setting cannot work.</summary>
    public void Validate()
    {
        ThrowIfNotPositive(SendBufferSize, nameof(SendBufferSize));
        ThrowIfNotPositive(ReceiveBufferSize, nameof(ReceiveBufferSize));
    }

    private static void ThrowIfNotPositive(
        int? value,
        string name)
    {
        if (value is { } size)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(size, name);
        }
    }
}
