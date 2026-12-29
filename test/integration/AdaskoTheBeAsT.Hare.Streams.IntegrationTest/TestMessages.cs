using System;
using System.Globalization;
using System.Linq;
using System.Text;

namespace AdaskoTheBeAsT.Hare.Streams.IntegrationTest;

internal static class TestMessages
{
    public static ReadOnlyMemory<byte> Body(string text) => Encoding.UTF8.GetBytes(text);

    public static string[] Texts(
        int count,
        string prefix = "m") =>
        [.. Enumerable.Range(0, count).Select(i => string.Create(CultureInfo.InvariantCulture, $"{prefix}{i}"))];

    public static ReadOnlyMemory<byte>[] Bodies(
        int count,
        string prefix = "m") =>
        [.. Texts(count, prefix).Select(Body)];
}
