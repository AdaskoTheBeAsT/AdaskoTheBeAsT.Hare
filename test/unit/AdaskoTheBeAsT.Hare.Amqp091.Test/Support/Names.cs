using System.Globalization;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>Creates numbered names that sort like their numbers.</summary>
internal static class Names
{
    public static string Of(
        string prefix,
        int number) =>
        string.Create(CultureInfo.InvariantCulture, $"{prefix}-{number:D4}");
}
