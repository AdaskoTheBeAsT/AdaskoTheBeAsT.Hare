using System;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>Reads bytes that are written like in the protocol documentation, with spaces between the fields.</summary>
internal static class Hex
{
    public static byte[] Parse(string text) =>
        Convert.FromHexString(text.Replace(" ", string.Empty, StringComparison.Ordinal));
}
